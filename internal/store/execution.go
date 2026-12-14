package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// TaskExecutionView combines the current TaskFlow task row with the stable
// remote execution binding, if one exists.
type TaskExecutionView struct {
	TaskID      int64            `json:"task_id"`
	Name        string           `json:"name"`
	Status      string           `json:"status"`
	Attempt     int              `json:"attempt"`
	MaxAttempts int              `json:"max_attempts"`
	LeaseOwner  *string          `json:"lease_owner,omitempty"`
	CreatedAt   time.Time        `json:"created_at"`
	Remote      *RemoteExecution `json:"remote_execution,omitempty"`
}

func (s *Store) GetTaskExecution(
	ctx context.Context,
	userID int64,
	taskID int64,
) (*TaskExecutionView, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var view TaskExecutionView
	var leaseOwner sql.NullString
	var executionID, nodeID, queryHash, reportType, remoteStatus sql.NullString
	var reportPath, reportSHA, remoteError sql.NullString
	var reportBytes sql.NullInt64
	var remoteCreated, remoteUpdated sql.NullTime

	err := s.db.QueryRowContext(queryCtx, `
		SELECT
			t.id, t.name, t.status, t.attempt, t.max_attempts,
			t.lease_owner, t.created_at,
			r.execution_id, r.node_id, r.query_hash, r.report_type,
			r.status, r.report_path, r.report_sha256, r.report_bytes,
			r.error, r.created_at, r.updated_at
		FROM tasks t
		LEFT JOIN remote_executions r ON r.task_id = t.id
		WHERE t.id = ? AND t.user_id = ?
	`, taskID, userID).Scan(
		&view.TaskID, &view.Name, &view.Status, &view.Attempt,
		&view.MaxAttempts, &leaseOwner, &view.CreatedAt,
		&executionID, &nodeID, &queryHash, &reportType,
		&remoteStatus, &reportPath, &reportSHA, &reportBytes,
		&remoteError, &remoteCreated, &remoteUpdated,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	if leaseOwner.Valid {
		view.LeaseOwner = &leaseOwner.String
	}

	if executionID.Valid {
		view.Remote = &RemoteExecution{
			ExecutionID:  executionID.String,
			TaskID:       view.TaskID,
			NodeID:       nodeID.String,
			QueryHash:    queryHash.String,
			ReportType:   reportType.String,
			Status:       remoteStatus.String,
			ReportPath:   reportPath.String,
			ReportSHA256: reportSHA.String,
			ReportBytes:  reportBytes.Int64,
			Error:        remoteError.String,
		}
		if remoteCreated.Valid {
			view.Remote.CreatedAt = remoteCreated.Time
		}
		if remoteUpdated.Valid {
			view.Remote.UpdatedAt = remoteUpdated.Time
		}
	}

	return &view, nil
}
