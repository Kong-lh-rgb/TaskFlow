package store

import (
	"context"
	"time"
)

// recoveryBatchSize 限制每个 Recovery tick 处理的任务数，
// 避免一次扫描/更新过多行导致长事务和锁等待。
const recoveryBatchSize = 200

type recoveryCandidate struct {
	ID          int64
	Attempt     int
	MaxAttempts int
}

// RecoverExpired 处理租约过期的任务：
// 达到最大次数的标记为 failed，其余安排指数退避重试。
//
// 这里刻意先做**无锁** SELECT 取出候选 ID，再按主键逐条条件更新。
//
// 旧实现直接执行
//
//	UPDATE tasks SET ... WHERE status='running' AND ...
//
// InnoDB 会扫描 idx_tasks_status_id 并先锁二级索引记录，再读/锁主键；
// 而 MarkCompleted 按主键更新后再维护二级索引，锁顺序相反，二者可能形成
// 1213 死锁。改为“无锁选 ID → 按主键条件更新”后，Recovery 与完成路径
// 都按 primary → secondary 的顺序加锁；SELECT 与 UPDATE 之间状态变化由
// UPDATE 的 status/attempt/lease 条件兜底，不会误改已完成/已续租的任务。
//
// 不采用 SELECT ... FOR UPDATE SKIP LOCKED：该锁定读会先锁二级索引，
// 再锁主键，仍保留 secondary → primary 的锁序反转；若在同一个事务里逐条
// 更新，还会扩大持锁窗口。无锁预选 + 条件主键更新的实现更简单，且多个
// Scheduler 并发时通过 RowsAffected 自然去重。
func (s *Store) RecoverExpired(
	ctx context.Context,
) (failed int64, retried int64, err error) {

	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	candidates, err := s.selectExpiredCandidates(queryCtx)
	if err != nil {
		return 0, 0, err
	}

	for _, candidate := range candidates {
		if candidate.Attempt >= candidate.MaxAttempts {
			ok, err := s.execWithRetry(
				queryCtx, "recovery_failed",
				func(ctx context.Context) (bool, error) {
					return s.markExpiredFailed(ctx, candidate.ID)
				},
			)
			if err != nil {
				return failed, retried, err
			}
			if ok {
				failed++
			}
			continue
		}

		ok, err := s.execWithRetry(
			queryCtx, "recovery_retry",
			func(ctx context.Context) (bool, error) {
				return s.markExpiredRetry(ctx, candidate.ID)
			},
		)
		if err != nil {
			return failed, retried, err
		}
		if ok {
			retried++
		}
	}

	return failed, retried, nil
}

// selectExpiredCandidates 只读取候选 ID，不获取任何行锁。
// 读取采用普通一致性读；之后每条 UPDATE 都会重新检查
// status / attempt / lease，因此候选过期不会破坏正确性。
func (s *Store) selectExpiredCandidates(
	ctx context.Context,
) ([]recoveryCandidate, error) {

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, attempt, max_attempts
		FROM tasks
		WHERE status = 'running'
		  AND (
		      lease_expires_at <= NOW(6)
		      OR lease_expires_at IS NULL
		  )
		ORDER BY id
		LIMIT ?
	`, recoveryBatchSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	candidates := make([]recoveryCandidate, 0, recoveryBatchSize)

	for rows.Next() {
		var candidate recoveryCandidate
		if err := rows.Scan(
			&candidate.ID,
			&candidate.Attempt,
			&candidate.MaxAttempts,
		); err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return candidates, nil
}

// markExpiredFailed 按主键更新，强制使用 PRIMARY 作为第一条访问路径。
func (s *Store) markExpiredFailed(
	ctx context.Context,
	taskID int64,
) (bool, error) {

	result, err := s.db.ExecContext(ctx, `
		UPDATE tasks
		SET status = 'failed',
		    lease_owner = NULL,
		    lease_expires_at = NULL,
		    next_run_at = NULL
		WHERE id = ?
		  AND status = 'running'
		  AND attempt >= max_attempts
		  AND (
		      lease_expires_at <= NOW(6)
		      OR lease_expires_at IS NULL
		  )
	`, taskID)
	if err != nil {
		return false, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}

	return affected > 0, nil
}

// markExpiredRetry 按主键更新，设置指数退避的 next_run_at。
func (s *Store) markExpiredRetry(
	ctx context.Context,
	taskID int64,
) (bool, error) {

	result, err := s.db.ExecContext(ctx, `
		UPDATE tasks
		SET status = 'pending',
		    lease_owner = NULL,
		    lease_expires_at = NULL,
		    next_run_at = DATE_ADD(
		        NOW(6),
		        INTERVAL LEAST(
		            64,
		            CAST(
		                POW(2, LEAST(attempt, 6))
		                AS UNSIGNED
		            )
		        ) SECOND
		    )
		WHERE id = ?
		  AND status = 'running'
		  AND attempt < max_attempts
		  AND (
		      lease_expires_at <= NOW(6)
		      OR lease_expires_at IS NULL
		  )
	`, taskID)
	if err != nil {
		return false, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}

	return affected > 0, nil
}
