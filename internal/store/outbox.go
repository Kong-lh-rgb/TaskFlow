package store

import (
	"context"
	"time"

	"taskflow/internal/task"
)

// PendingEvents 返回尚未发布的 Outbox 事件。
func (s *Store) PendingEvents(
	ctx context.Context,
	limit int,
) ([]task.Event, error) {

	queryCtx, cancel := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancel()

	rows, err := s.db.QueryContext(queryCtx, `
		SELECT id, task_id
		FROM outbox_events
		WHERE published_at IS NULL
		ORDER BY id
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events := make([]task.Event, 0)

	for rows.Next() {
		var event task.Event

		if err := rows.Scan(
			&event.ID, &event.TaskID,
		); err != nil {
			return nil, err
		}

		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return events, nil
}

// MarkEventPublished 在 Broker 确认后标记事件已发布。
func (s *Store) MarkEventPublished(
	ctx context.Context,
	eventID int64,
) error {

	updateCtx, cancel := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancel()

	_, err := s.db.ExecContext(updateCtx, `
		UPDATE outbox_events
		SET published_at = NOW(6)
		WHERE id = ?
		  AND published_at IS NULL
	`, eventID)

	return err
}
