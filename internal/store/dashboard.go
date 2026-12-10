package store

import (
	"context"
	"database/sql"
	"time"
)

type NodeSummary struct {
	NodeID    string `json:"node_id"`
	Total     int64  `json:"total"`
	Running   int64  `json:"running"`
	Completed int64  `json:"completed"`
	Failed    int64  `json:"failed"`
}

type DashboardSummary struct {
	Tasks              map[string]int64 `json:"tasks"`
	TaskTypes          map[string]int64 `json:"task_types"`
	RemoteStatuses     map[string]int64 `json:"remote_statuses"`
	Nodes              []NodeSummary    `json:"nodes"`
	RunningLeaseOwners int64            `json:"running_lease_owners"`
	GeneratedAt        time.Time        `json:"generated_at"`
}

func (s *Store) DashboardSummary(
	ctx context.Context,
) (*DashboardSummary, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	summary := &DashboardSummary{
		Tasks: map[string]int64{
			"pending": 0, "running": 0, "completed": 0, "failed": 0,
		},
		TaskTypes: make(map[string]int64),
		RemoteStatuses: map[string]int64{
			"submitting": 0, "queued": 0, "running": 0,
			"completed": 0, "failed": 0, "canceled": 0,
		},
		GeneratedAt: time.Now().UTC(),
	}

	rows, err := s.db.QueryContext(queryCtx, `
		SELECT status, COUNT(*) FROM tasks GROUP BY status
	`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			rows.Close()
			return nil, err
		}
		summary.Tasks[status] = count
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	rows, err = s.db.QueryContext(queryCtx, `
		SELECT name, COUNT(*) FROM tasks GROUP BY name ORDER BY COUNT(*) DESC
	`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var name string
		var count int64
		if err := rows.Scan(&name, &count); err != nil {
			rows.Close()
			return nil, err
		}
		summary.TaskTypes[name] = count
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	rows, err = s.db.QueryContext(queryCtx, `
		SELECT status, COUNT(*) FROM remote_executions GROUP BY status
	`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			rows.Close()
			return nil, err
		}
		summary.RemoteStatuses[status] = count
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	rows, err = s.db.QueryContext(queryCtx, `
		SELECT
			node_id,
			COUNT(*) AS total,
			SUM(status = 'running') AS running,
			SUM(status = 'completed') AS completed,
			SUM(status = 'failed') AS failed
		FROM remote_executions
		GROUP BY node_id
		ORDER BY node_id
	`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var node NodeSummary
		var running, completed, failed sql.NullInt64
		if err := rows.Scan(
			&node.NodeID, &node.Total,
			&running, &completed, &failed,
		); err != nil {
			rows.Close()
			return nil, err
		}
		node.Running = running.Int64
		node.Completed = completed.Int64
		node.Failed = failed.Int64
		summary.Nodes = append(summary.Nodes, node)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	if err := s.db.QueryRowContext(queryCtx, `
		SELECT COUNT(DISTINCT lease_owner)
		FROM tasks
		WHERE status = 'running' AND lease_owner IS NOT NULL
	`).Scan(&summary.RunningLeaseOwners); err != nil {
		return nil, err
	}

	return summary, nil
}
