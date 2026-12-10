package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

// ErrRemoteExecutionConflict 表示同一个 task_id 已绑定到不同的远端执行参数。
var ErrRemoteExecutionConflict = errors.New(
	"remote execution binding conflict",
)

// RemoteExecution 是 MySQL 中持久化的远端执行绑定。
type RemoteExecution struct {
	ExecutionID  string    `json:"execution_id"`
	TaskID       int64     `json:"task_id"`
	NodeID       string    `json:"node_id"`
	QueryHash    string    `json:"query_hash"`
	ReportType   string    `json:"report_type"`
	Status       string    `json:"status"`
	ReportPath   string    `json:"report_path,omitempty"`
	ReportSHA256 string    `json:"report_sha256,omitempty"`
	ReportBytes  int64     `json:"report_bytes,omitempty"`
	Error        string    `json:"error,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// EnsureRemoteExecution 在调用远端之前持久化执行标识与节点绑定。
//
// 同一个 task_id 只允许一行：并发 Worker 会争用 uk_remote_executions_task，
// 败者读取胜者的 execution_id。参数不一致时返回冲突，不会创建第二个执行。
func (s *Store) EnsureRemoteExecution(
	ctx context.Context,
	taskID int64,
	nodeID string,
	queryHash string,
	reportType string,
	executionID string,
) (*RemoteExecution, error) {

	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	existing, err := s.getRemoteExecution(queryCtx, taskID)
	if err == nil {
		return checkRemoteBinding(
			existing, nodeID, queryHash, reportType,
		)
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, err
	}

	_, err = s.db.ExecContext(queryCtx, `
		INSERT INTO remote_executions (
			execution_id, task_id, node_id, query_hash,
			report_type, status
		) VALUES (?, ?, ?, ?, ?, 'submitting')
	`, executionID, taskID, nodeID, queryHash, reportType)

	if err != nil {
		if !isDuplicateKey(err) {
			return nil, fmt.Errorf(
				"insert remote execution: %w", err,
			)
		}

		// 另一个 Worker 先插入，或者 execution_id 本身碰撞。
		existing, getErr := s.getRemoteExecution(queryCtx, taskID)
		if getErr != nil {
			if errors.Is(getErr, ErrNotFound) {
				return nil, fmt.Errorf(
					"execution_id %q already exists for another task",
					executionID,
				)
			}
			return nil, getErr
		}

		return checkRemoteBinding(
			existing, nodeID, queryHash, reportType,
		)
	}

	created, err := s.getRemoteExecution(queryCtx, taskID)
	if err != nil {
		return nil, err
	}

	return created, nil
}

// GetRemoteExecution 按 task_id 读取绑定。
func (s *Store) GetRemoteExecution(
	ctx context.Context,
	taskID int64,
) (*RemoteExecution, error) {

	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	return s.getRemoteExecution(queryCtx, taskID)
}

func (s *Store) getRemoteExecution(
	ctx context.Context,
	taskID int64,
) (*RemoteExecution, error) {

	row := s.db.QueryRowContext(ctx, `
		SELECT execution_id, task_id, node_id, query_hash,
		       report_type, status, report_path, report_sha256,
		       report_bytes, error, created_at, updated_at
		FROM remote_executions
		WHERE task_id = ?
	`, taskID)

	return scanRemoteExecution(row)
}

// UpdateRemoteExecution 更新绑定状态/产物信息。
// 它不改变 execution_id，也不与 Go Worker 的 attempt 绑定。
func (s *Store) UpdateRemoteExecution(
	ctx context.Context,
	executionID string,
	status string,
	reportPath string,
	reportSHA256 string,
	reportBytes int64,
	errMessage string,
) error {

	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	result, err := s.db.ExecContext(queryCtx, `
		UPDATE remote_executions
		SET status = ?,
		    report_path = NULLIF(?, ''),
		    report_sha256 = NULLIF(?, ''),
		    report_bytes = NULLIF(?, 0),
		    error = NULLIF(?, '')
		WHERE execution_id = ?
	`, status, reportPath, reportSHA256, reportBytes, errMessage, executionID)
	if err != nil {
		return fmt.Errorf("update remote execution: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		// MySQL 默认返回“实际变更行数”；状态/产物没有变化时也是 0。
		// 需要区分“行不存在”和“无需更新”。
		var exists int
		err := s.db.QueryRowContext(queryCtx, `
			SELECT 1 FROM remote_executions WHERE execution_id = ?
		`, executionID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}

	return nil
}

func checkRemoteBinding(
	existing *RemoteExecution,
	nodeID string,
	queryHash string,
	reportType string,
) (*RemoteExecution, error) {
	if existing.NodeID != nodeID ||
		existing.QueryHash != queryHash ||
		existing.ReportType != reportType {
		return nil, fmt.Errorf(
			"%w: task=%d execution=%s node=%s query=%s report_type=%s",
			ErrRemoteExecutionConflict,
			existing.TaskID, existing.ExecutionID,
			existing.NodeID, existing.QueryHash,
			existing.ReportType,
		)
	}

	return existing, nil
}

func scanRemoteExecution(
	row *sql.Row,
) (*RemoteExecution, error) {
	var execution RemoteExecution
	var reportPath, reportSHA, errMessage sql.NullString
	var reportBytes sql.NullInt64

	err := row.Scan(
		&execution.ExecutionID,
		&execution.TaskID,
		&execution.NodeID,
		&execution.QueryHash,
		&execution.ReportType,
		&execution.Status,
		&reportPath,
		&reportSHA,
		&reportBytes,
		&errMessage,
		&execution.CreatedAt,
		&execution.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	if reportPath.Valid {
		execution.ReportPath = reportPath.String
	}
	if reportSHA.Valid {
		execution.ReportSHA256 = reportSHA.String
	}
	if reportBytes.Valid {
		execution.ReportBytes = reportBytes.Int64
	}
	if errMessage.Valid {
		execution.Error = errMessage.String
	}

	return &execution, nil
}

func isDuplicateKey(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}
