package store

import (
	"context"
	"time"
)

// RecoverExpired 处理租约过期的任务：
// 达到最大次数的标记为 failed，其余安排指数退避重试。
func (s *Store) RecoverExpired(
	ctx context.Context,
) (failed int64, retried int64, err error) {

	queryCtx, cancel := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancel()

	// 1. 已达到最大次数：标记为 failed
	result, err := s.db.ExecContext(queryCtx, `
		UPDATE tasks
		SET status = 'failed',
		    lease_owner = NULL,
		    lease_expires_at = NULL,
		    next_run_at = NULL
		WHERE status = 'running'
		  AND attempt >= max_attempts
		  AND (
		      lease_expires_at <= NOW(6)
		      OR lease_expires_at IS NULL
		  )
	`)
	if err != nil {
		return 0, 0, err
	}

	failed, err = result.RowsAffected()
	if err != nil {
		return 0, 0, err
	}

	// 2. 未达到最大次数：安排下一次执行
	// 通过 SQL CASE 计算 2、4、8... 秒，最多等待 64 秒。
	result, err = s.db.ExecContext(queryCtx, `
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
		WHERE status = 'running'
		  AND attempt < max_attempts
		  AND (
		      lease_expires_at <= NOW(6)
		      OR lease_expires_at IS NULL
		  )
	`)
	if err != nil {
		return failed, 0, err
	}

	retried, err = result.RowsAffected()
	if err != nil {
		return failed, 0, err
	}

	return failed, retried, nil
}
