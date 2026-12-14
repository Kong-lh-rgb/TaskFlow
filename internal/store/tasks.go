package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"taskflow/internal/task"
)

// ClaimTask 在事务中认领任务。
// taskID > 0 时只认领指定任务，否则轮询下一个可执行任务。
// owner 会写入 lease_owner，仅用于观测/排查；
// 并发正确性仍由 status + attempt + lease_expires_at 保证。
// 返回 (nil, nil) 表示当前没有可认领的任务。
func (s *Store) ClaimTask(
	ctx context.Context,
	taskID int64,
	owner string,
) (*task.Task, error) {

	claimCtx, cancel := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancel()

	tx, err := s.db.BeginTx(claimCtx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	query := `
		SELECT id, name, description, attempt, max_attempts
		FROM tasks
		WHERE status = 'pending'
		  AND attempt < max_attempts
		  AND (
		      next_run_at IS NULL
		      OR next_run_at <= NOW(6)
		  )`

	args := make([]any, 0, 1)

	if taskID > 0 {
		query += `
		  AND id = ?
		LIMIT 1
		FOR UPDATE SKIP LOCKED`
		args = append(args, taskID)
	} else {
		query += `
		ORDER BY id
		LIMIT 1
		FOR UPDATE SKIP LOCKED`
	}

	t := &task.Task{}
	var oldAttempt int

	err = tx.QueryRowContext(
		claimCtx, query, args...,
	).Scan(
		&t.ID,
		&t.Name,
		&t.Description,
		&oldAttempt,
		&t.MaxAttempts,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	// 设置执行版本和租约
	t.Attempt = oldAttempt + 1
	t.Status = "running"

	_, err = tx.ExecContext(claimCtx, `
		UPDATE tasks
		SET status = 'running',
		    attempt = ?,
		    next_run_at = NULL,
		    lease_owner = ?,
		    lease_expires_at =
		        DATE_ADD(NOW(6), INTERVAL ? SECOND)
		WHERE id = ?
		  AND status = 'pending'
	`, t.Attempt, owner, task.LeaseSeconds, t.ID)

	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return t, nil
}

// RenewLease 延续任务租约。返回 false 表示租约已丢失
// （任务版本变化、持有者变化或租约已过期）。
func (s *Store) RenewLease(
	ctx context.Context,
	taskID int64,
	attempt int,
	owner string,
) (bool, error) {

	queryCtx, cancel := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancel()

	result, err := s.db.ExecContext(queryCtx, `
		UPDATE tasks
		SET lease_expires_at =
		    DATE_ADD(NOW(6), INTERVAL ? SECOND)
		WHERE id = ?
		  AND status = 'running'
		  AND attempt = ?
		  AND lease_owner = ?
		  AND lease_expires_at > NOW(6)
	`, task.LeaseSeconds, taskID, attempt, owner)

	if err != nil {
		return false, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}

	return affected > 0, nil
}

// MarkCompleted 持久化执行结果。
// 返回 false 表示结果已过期（租约丢失或版本不匹配）。
func (s *Store) MarkCompleted(
	ctx context.Context,
	taskID int64,
	attempt int,
	value string,
) (bool, error) {

	queryCtx, cancel := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancel()

	return s.execWithRetry(
		queryCtx, "mark_completed",
		func(ctx context.Context) (bool, error) {
			result, err := s.db.ExecContext(ctx, `
				UPDATE tasks
				SET status = 'completed',
				    result = ?,
				    lease_owner = NULL,
				    lease_expires_at = NULL,
				    next_run_at = NULL
				WHERE id = ?
				  AND status = 'running'
				  AND attempt = ?
				  AND lease_expires_at > NOW(6)
			`, value, taskID, attempt)
			if err != nil {
				return false, err
			}

			affected, err := result.RowsAffected()
			if err != nil {
				return false, err
			}

			return affected > 0, nil
		},
	)
}

// MarkFailedPermanently 标记永久失败。
// 返回 false 表示结果已过期。
func (s *Store) MarkFailedPermanently(
	ctx context.Context,
	taskID int64,
	attempt int,
) (bool, error) {

	queryCtx, cancel := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancel()

	return s.execWithRetry(
		queryCtx, "mark_failed_permanently",
		func(ctx context.Context) (bool, error) {
			result, err := s.db.ExecContext(ctx, `
				UPDATE tasks
				SET status = 'failed',
				    lease_owner = NULL,
				    lease_expires_at = NULL,
				    next_run_at = NULL
				WHERE id = ?
				  AND status = 'running'
				  AND attempt = ?
				  AND lease_expires_at > NOW(6)
			`, taskID, attempt)
			if err != nil {
				return false, err
			}

			affected, err := result.RowsAffected()
			if err != nil {
				return false, err
			}

			return affected > 0, nil
		},
	)
}

// ScheduleRetry 安排下一次执行。
// 返回 false 表示结果已过期。
func (s *Store) ScheduleRetry(
	ctx context.Context,
	taskID int64,
	attempt int,
	delaySeconds int,
) (bool, error) {

	queryCtx, cancel := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancel()

	return s.execWithRetry(
		queryCtx, "schedule_retry",
		func(ctx context.Context) (bool, error) {
			result, err := s.db.ExecContext(ctx, `
				UPDATE tasks
				SET status = 'pending',
				    lease_owner = NULL,
				    lease_expires_at = NULL,
				    next_run_at =
				        DATE_ADD(NOW(6), INTERVAL ? SECOND)
				WHERE id = ?
				  AND status = 'running'
				  AND attempt = ?
				  AND lease_expires_at > NOW(6)
			`, delaySeconds, taskID, attempt)
			if err != nil {
				return false, err
			}

			affected, err := result.RowsAffected()
			if err != nil {
				return false, err
			}

			return affected > 0, nil
		},
	)
}

// CreateTask 在同一事务内创建任务和 Outbox 事件。
// 不提供幂等语义，仅供内部/测试使用；HTTP 入口请使用
// CreateTaskIdempotent。
func (s *Store) CreateTask(
	ctx context.Context,
	userID int64,
	name string,
	description string,
) (task.Task, error) {

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return task.Task{}, err
	}
	defer tx.Rollback()

	taskID, err := insertTaskAndOutbox(
		ctx, tx, userID, name, description,
	)
	if err != nil {
		return task.Task{}, err
	}

	if err := tx.Commit(); err != nil {
		return task.Task{}, err
	}

	return task.Task{
		ID:          taskID,
		UserID:      userID,
		Name:        name,
		Description: description,
		Status:      "pending",
	}, nil
}

// ListTasks 返回指定用户最近的任务列表。
func (s *Store) ListTasks(
	ctx context.Context,
	userID int64,
	limit int,
) ([]task.Task, error) {

	rows, err := s.db.QueryContext(ctx, `
		SELECT
			id,
			user_id,
			name,
			description,
			status,
			attempt,
			max_attempts,
			result,
			created_at,
			lease_owner
		FROM tasks
		WHERE user_id = ?
		ORDER BY id DESC
		LIMIT ?
	`, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	tasks := make([]task.Task, 0)

	for rows.Next() {
		var t task.Task
		var result sql.NullString
		var leaseOwner sql.NullString

		err := rows.Scan(
			&t.ID,
			&t.UserID,
			&t.Name,
			&t.Description,
			&t.Status,
			&t.Attempt,
			&t.MaxAttempts,
			&result,
			&t.CreatedAt,
			&leaseOwner,
		)
		if err != nil {
			return nil, err
		}

		if result.Valid {
			t.Result = &result.String
		}
		if leaseOwner.Valid {
			t.LeaseOwner = &leaseOwner.String
		}

		tasks = append(tasks, t)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return tasks, nil
}

// GetTask 按 ID 查询任务，不存在时返回 ErrNotFound。
// 这是内部/Worker 视图，不做用户过滤；HTTP 入口必须使用 GetTaskForUser。
func (s *Store) GetTask(
	ctx context.Context,
	taskID int64,
) (*task.Task, error) {

	t, err := s.scanTask(s.db.QueryRowContext(ctx, `
		SELECT
			id,
			user_id,
			name,
			description,
			status,
			attempt,
			max_attempts,
			result,
			created_at,
			lease_owner
		FROM tasks
		WHERE id = ?
	`, taskID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	return t, nil
}

// GetTaskForUser returns a task only when it belongs to userID.
// Another user's task is indistinguishable from a missing task.
func (s *Store) GetTaskForUser(
	ctx context.Context,
	userID int64,
	taskID int64,
) (*task.Task, error) {
	t, err := s.scanTask(s.db.QueryRowContext(ctx, `
		SELECT
			id,
			user_id,
			name,
			description,
			status,
			attempt,
			max_attempts,
			result,
			created_at,
			lease_owner
		FROM tasks
		WHERE id = ? AND user_id = ?
	`, taskID, userID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	return t, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func (s *Store) scanTask(row rowScanner) (*task.Task, error) {
	var t task.Task
	var result sql.NullString
	var leaseOwner sql.NullString

	err := row.Scan(
		&t.ID,
		&t.UserID,
		&t.Name,
		&t.Description,
		&t.Status,
		&t.Attempt,
		&t.MaxAttempts,
		&result,
		&t.CreatedAt,
		&leaseOwner,
	)
	if err != nil {
		return nil, err
	}

	if result.Valid {
		t.Result = &result.String
	}
	if leaseOwner.Valid {
		t.LeaseOwner = &leaseOwner.String
	}

	return &t, nil
}
