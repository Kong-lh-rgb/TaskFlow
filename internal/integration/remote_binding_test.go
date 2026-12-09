package integration

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"taskflow/internal/store"
)

// TestRemoteExecutionBindingIsStableAndIdempotent verifies the MySQL side of
// V2: all attempts for one task reuse one execution_id, and changed remote
// parameters are rejected.
func TestRemoteExecutionBindingIsStableAndIdempotent(t *testing.T) {
	env := newTestEnv(t)

	// This table has no FK to tasks; use a synthetic high ID and clean it up.
	taskID := time.Now().UnixNano() / 1000
	t.Cleanup(func() {
		_, _ = env.db.Exec(
			"DELETE FROM remote_executions WHERE task_id = ?", taskID,
		)
	})

	ctx := context.Background()
	const nodeID = "node-1"
	const hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	first, err := env.store.EnsureRemoteExecution(
		ctx, taskID, nodeID, hash, "research_report", "exec-one",
	)
	if err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	if first.ExecutionID != "exec-one" || first.Status != "submitting" {
		t.Fatalf("unexpected first binding: %+v", first)
	}

	second, err := env.store.EnsureRemoteExecution(
		ctx, taskID, nodeID, hash, "research_report", "exec-two",
	)
	if err != nil {
		t.Fatalf("second ensure: %v", err)
	}
	if second.ExecutionID != first.ExecutionID {
		t.Fatalf(
			"execution id changed: %s -> %s",
			first.ExecutionID, second.ExecutionID,
		)
	}

	_, err = env.store.EnsureRemoteExecution(
		ctx, taskID, nodeID,
		"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		"research_report", "exec-three",
	)
	if !errors.Is(err, store.ErrRemoteExecutionConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}

	// Concurrent attempts must still converge on one row/execution ID.
	var wg sync.WaitGroup
	ids := make(chan string, 12)
	errs := make(chan error, 12)

	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			binding, err := env.store.EnsureRemoteExecution(
				ctx, taskID, nodeID, hash, "research_report",
				fmt.Sprintf("race-%02d", i),
			)
			if err != nil {
				errs <- err
				return
			}
			ids <- binding.ExecutionID
		}(i)
	}

	wg.Wait()
	close(ids)
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent ensure: %v", err)
	}
	for id := range ids {
		if id != first.ExecutionID {
			t.Fatalf(
				"concurrent ensure returned different execution id: %s",
				id,
			)
		}
	}

	var count int
	if err := env.db.QueryRow(`
		SELECT COUNT(*) FROM remote_executions WHERE task_id = ?
	`, taskID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("remote_executions rows=%d want=1", count)
	}
}
