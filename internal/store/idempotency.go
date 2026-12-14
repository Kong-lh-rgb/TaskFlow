package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"taskflow/internal/task"
)

// 幂等相关错误。HTTP 层据此映射状态码。
var (
	// ErrIdempotencyConflict 表示同一个 Key 被用于不同的请求参数。
	ErrIdempotencyConflict = errors.New(
		"idempotency key reused with different parameters",
	)

	// ErrRetryable 表示锁等待超时、死锁等可重试的数据库错误。
	ErrRetryable = errors.New("retryable database error")
)

// createTaskTimeout 限制创建任务事务的等待时间，
// 避免在唯一索引冲突时无限等待。
const createTaskTimeout = 10 * time.Second

// CreateTaskIdempotent 在同一个事务内写入 tasks、outbox_events
// 和 idempotency_records。
//
// 返回 created=false 表示命中了已提交的幂等记录，
// 此时 task 是原任务，不会创建新的任务或 Outbox 事件。
func (s *Store) CreateTaskIdempotent(
	ctx context.Context,
	userID int64,
	key string,
	requestHash string,
	name string,
	description string,
) (task.Task, bool, error) {

	opCtx, cancel := context.WithTimeout(ctx, createTaskTimeout)
	defer cancel()

	tx, err := s.db.BeginTx(opCtx, nil)
	if err != nil {
		return task.Task{}, false, wrapRetryable(err)
	}
	defer tx.Rollback()

	taskID, err := insertTaskAndOutbox(
		opCtx, tx, userID, name, description,
	)
	if err != nil {
		return task.Task{}, false, wrapRetryable(err)
	}

	// 唯一索引 (user_id, idempotency_key) 是并发正确性的唯一保证：
	// 冲突时 MySQL 会等待另一事务提交或回滚，
	// 因此不需要（也不能）先 SELECT 再 INSERT。
	_, err = tx.ExecContext(opCtx, `
		INSERT INTO idempotency_records
			(user_id, idempotency_key, request_hash, task_id)
		VALUES (?, ?, ?, ?)
	`, userID, key, requestHash, taskID)

	if err != nil {
		if !isDuplicateIdempotencyKey(err) {
			return task.Task{}, false, wrapRetryable(err)
		}

		// 回滚本次未提交的任务和 Outbox 事件
		if rbErr := tx.Rollback(); rbErr != nil &&
			!errors.Is(rbErr, sql.ErrTxDone) {
			return task.Task{}, false, rbErr
		}

		return s.resolveIdempotent(opCtx, userID, key, requestHash)
	}

	if err := tx.Commit(); err != nil {
		return task.Task{}, false, wrapRetryable(err)
	}

	return task.Task{
		ID:          taskID,
		UserID:      userID,
		Name:        name,
		Description: description,
		Status:      "pending",
	}, true, nil
}

// FindIdempotentTask is the pre-flight lookup used before consuming a rate
// limit slot. It lets a replay return the original task without charging the
// user again. The unique index still arbitrates concurrent first submissions.
func (s *Store) FindIdempotentTask(
	ctx context.Context,
	userID int64,
	key string,
	requestHash string,
) (*task.Task, bool, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	var storedHash string
	var taskID int64

	err := s.db.QueryRowContext(queryCtx, `
		SELECT request_hash, task_id
		FROM idempotency_records
		WHERE user_id = ? AND idempotency_key = ?
	`, userID, key).Scan(&storedHash, &taskID)

	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, wrapRetryable(err)
	}

	if storedHash != requestHash {
		return nil, false, ErrIdempotencyConflict
	}

	t, err := s.GetTask(queryCtx, taskID)
	if err != nil {
		return nil, false, err
	}

	return t, true, nil
}

// resolveIdempotent 在事务回滚后读取已提交的幂等记录：
// Hash 相同返回原任务；不同则返回 ErrIdempotencyConflict。
func (s *Store) resolveIdempotent(
	ctx context.Context,
	userID int64,
	key string,
	requestHash string,
) (task.Task, bool, error) {

	var storedHash string
	var taskID int64

	err := s.db.QueryRowContext(ctx, `
		SELECT request_hash, task_id
		FROM idempotency_records
		WHERE user_id = ? AND idempotency_key = ?
	`, userID, key).Scan(&storedHash, &taskID)

	if errors.Is(err, sql.ErrNoRows) {
		// 唯一约束冲突后记录却不可见，属于异常状态。
		return task.Task{}, false, fmt.Errorf(
			"idempotency record %q not found after duplicate key error",
			key,
		)
	}
	if err != nil {
		return task.Task{}, false, wrapRetryable(err)
	}

	if storedHash != requestHash {
		return task.Task{}, false, ErrIdempotencyConflict
	}

	t, err := s.GetTask(ctx, taskID)
	if err != nil {
		return task.Task{}, false, fmt.Errorf(
			"load task %d for idempotency key: %w",
			taskID, err,
		)
	}

	return *t, false, nil
}

// insertTaskAndOutbox 在事务内创建任务和对应的 Outbox 事件。
func insertTaskAndOutbox(
	ctx context.Context,
	tx *sql.Tx,
	userID int64,
	name string,
	description string,
) (int64, error) {

	result, err := tx.ExecContext(ctx, `
		INSERT INTO tasks (user_id, name, description, status)
		VALUES (?, ?, ?, 'pending')
	`, userID, name, description)
	if err != nil {
		return 0, err
	}

	taskID, err := result.LastInsertId()
	if err != nil {
		return 0, err
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO outbox_events (task_id, event_type)
		VALUES (?, 'task.created')
	`, taskID)
	if err != nil {
		return 0, err
	}

	return taskID, nil
}

// isDuplicateIdempotencyKey 精确识别幂等表的唯一键冲突。
func isDuplicateIdempotencyKey(err error) bool {
	var mysqlErr *mysql.MySQLError

	if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1062 {
		return false
	}

	// MySQL 8 的错误信息包含表名和索引名，
	// 这里同时接受表名和唯一索引名，避免版本差异。
	msg := strings.ToLower(mysqlErr.Message)
	return strings.Contains(msg, "idempotency_records") ||
		strings.Contains(msg, "uk_idempotency_user_key") ||
		strings.Contains(msg, "uk_idempotency_key")
}

// wrapRetryable 把锁等待超时和死锁标记为可重试错误。
func wrapRetryable(err error) error {
	var mysqlErr *mysql.MySQLError

	if errors.As(err, &mysqlErr) &&
		(mysqlErr.Number == 1205 || mysqlErr.Number == 1213) {
		return fmt.Errorf("%w: %v", ErrRetryable, err)
	}

	return err
}
