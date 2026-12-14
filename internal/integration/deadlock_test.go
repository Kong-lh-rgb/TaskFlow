package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// 本文件针对第一轮压测发现的
// MarkCompleted（主键 UPDATE → 二级索引）与
// RecoverExpired（按 status 扫描 running → 主键）之间的 1213 死锁。
//
// 这些测试直接使用 Store 的真实 SQL，不启动 Worker/Consumer，
// 因此不会重新执行 Executor，也不会依赖轮询/队列行为。

func insertRunningTaskForDeadlockTest(
	t *testing.T,
	env *testEnv,
	name string,
	attempt int,
	maxAttempts int,
	leaseSeconds int,
) int64 {
	t.Helper()

	result, err := env.db.Exec(`
		INSERT INTO tasks (
			user_id, name, description, status, attempt, max_attempts,
			lease_owner, lease_expires_at
		)
		VALUES (
			?, ?, 'deadlock-test', 'running', ?, ?, 'deadlock-test',
			DATE_ADD(NOW(6), INTERVAL ? SECOND)
		)
	`, env.userID, name, attempt, maxAttempts, leaseSeconds)
	if err != nil {
		t.Fatalf("insert running task: %v", err)
	}

	id, err := result.LastInsertId()
	if err != nil {
		t.Fatalf("last insert id: %v", err)
	}

	return id
}

func cleanupDeadlockTestTasks(t *testing.T, env *testEnv, name string) {
	t.Helper()
	t.Cleanup(func() {
		_, _ = env.db.Exec("DELETE FROM tasks WHERE name = ?", name)
	})
}

func mysqlErrorNumber(err error) uint16 {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		return mysqlErr.Number
	}
	return 0
}

func isDeadlockOrLockWait(err error) bool {
	switch mysqlErrorNumber(err) {
	case 1213, 1205:
		return true
	default:
		return false
	}
}

// TestConcurrentMarkCompletedAndRecovery 让大量 MarkCompleted 与
// 持续的 RecoverExpired 并发执行。所有任务租约有效，Recovery 不应修改它们，
// 但旧实现会扫描并锁住 running 的二级索引记录，从而与完成更新形成
// secondary → primary / primary → secondary 的锁序反转。
//
// 断言：
//   - MarkCompleted 与 RecoverExpired 都不返回错误；
//   - 所有任务最终 completed，attempt 不变，lease 字段清空；
//   - 没有任务被 Recovery 改成 pending。
func TestConcurrentMarkCompletedAndRecovery(t *testing.T) {
	env := newTestEnv(t)

	const taskCount = 500
	name := fmt.Sprintf(
		"deadlock-concurrent-complete-%d", time.Now().UnixNano(),
	)
	cleanupDeadlockTestTasks(t, env, name)

	ids := make([]int64, 0, taskCount)
	for i := 0; i < taskCount; i++ {
		ids = append(ids, insertRunningTaskForDeadlockTest(
			t, env, name, 1, 3, 30,
		))
	}

	ctx, cancel := context.WithTimeout(
		context.Background(), 30*time.Second,
	)
	defer cancel()

	var recoveryCalls atomic.Int64
	var recoveryErrors atomic.Int64
	var recoveryDeadlocks atomic.Int64

	stopRecovery := make(chan struct{})
	var recoveryWG sync.WaitGroup
	recoveryWG.Add(1)

	go func() {
		defer recoveryWG.Done()

		for {
			select {
			case <-stopRecovery:
				return
			default:
			}

			_, _, err := env.store.RecoverExpired(ctx)
			if err != nil {
				recoveryErrors.Add(1)
				if isDeadlockOrLockWait(err) {
					recoveryDeadlocks.Add(1)
				}
				t.Logf("RecoverExpired error: %v", err)
			}
			recoveryCalls.Add(1)

			time.Sleep(time.Millisecond)
		}
	}()

	var next atomic.Int64
	var markErrors atomic.Int64
	var markDeadlocks atomic.Int64
	var markCompleted atomic.Int64
	var markStale atomic.Int64

	var completers sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		completers.Add(1)

		go func() {
			defer completers.Done()

			for {
				i := int(next.Add(1)) - 1
				if i >= len(ids) {
					return
				}

				ok, err := env.store.MarkCompleted(
					ctx, ids[i], 1, "completed-by-deadlock-test",
				)
				if err != nil {
					markErrors.Add(1)
					if isDeadlockOrLockWait(err) {
						markDeadlocks.Add(1)
					}
					t.Logf("MarkCompleted task=%d error: %v", ids[i], err)
					continue
				}

				if ok {
					markCompleted.Add(1)
				} else {
					markStale.Add(1)
				}
			}
		}()
	}

	completers.Wait()
	close(stopRecovery)
	recoveryWG.Wait()

	t.Logf(
		"completed=%d stale=%d markErrors=%d markDeadlocks=%d "+
			"recoveryCalls=%d recoveryErrors=%d recoveryDeadlocks=%d",
		markCompleted.Load(), markStale.Load(),
		markErrors.Load(), markDeadlocks.Load(),
		recoveryCalls.Load(), recoveryErrors.Load(),
		recoveryDeadlocks.Load(),
	)

	if markErrors.Load() != 0 || recoveryErrors.Load() != 0 {
		t.Fatalf(
			"concurrent completion/recovery returned errors: "+
				"mark=%d (deadlock=%d), recovery=%d (deadlock=%d)",
			markErrors.Load(), markDeadlocks.Load(),
			recoveryErrors.Load(), recoveryDeadlocks.Load(),
		)
	}

	if markCompleted.Load() != taskCount {
		t.Fatalf(
			"expected %d completed, got %d (stale=%d)",
			taskCount, markCompleted.Load(), markStale.Load(),
		)
	}

	var completed, pending, running int
	if err := env.db.QueryRow(`
		SELECT
			COUNT(CASE WHEN status = 'completed' THEN 1 END),
			COUNT(CASE WHEN status = 'pending' THEN 1 END),
			COUNT(CASE WHEN status = 'running' THEN 1 END)
		FROM tasks
		WHERE name = ?
	`, name).Scan(&completed, &pending, &running); err != nil {
		t.Fatalf("query final states: %v", err)
	}

	if completed != taskCount || pending != 0 || running != 0 {
		t.Fatalf(
			"inconsistent final states: completed=%d pending=%d running=%d",
			completed, pending, running,
		)
	}

	var wrongAttempt, nonNullLease int
	if err := env.db.QueryRow(`
		SELECT
			COUNT(CASE WHEN attempt <> 1 THEN 1 END),
			COUNT(CASE WHEN lease_owner IS NOT NULL
			            OR lease_expires_at IS NOT NULL THEN 1 END)
		FROM tasks
		WHERE name = ?
	`, name).Scan(&wrongAttempt, &nonNullLease); err != nil {
		t.Fatalf("query fencing fields: %v", err)
	}
	if wrongAttempt != 0 || nonNullLease != 0 {
		t.Fatalf(
			"fencing fields corrupted: wrongAttempt=%d nonNullLease=%d",
			wrongAttempt, nonNullLease,
		)
	}
}

// TestRecoveryExpiredTasksWithConcurrentLateCompletion 覆盖新的
// Recovery 路径：先无锁选出过期任务，再按主键逐条条件更新。
//
// 同时让迟到的 MarkCompleted 竞争：
//   - 过期任务的 MarkCompleted 必须返回 false，不能覆盖 Recovery 的结果；
//   - 未过期任务必须正常 completed；
//   - 达到 max_attempts 的过期任务必须 failed，其余必须 pending + next_run_at。
func TestRecoveryExpiredTasksWithConcurrentLateCompletion(t *testing.T) {
	env := newTestEnv(t)

	name := fmt.Sprintf(
		"deadlock-recovery-expired-%d", time.Now().UnixNano(),
	)
	cleanupDeadlockTestTasks(t, env, name)

	const expiredRetry = 20
	const expiredFailed = 10
	const active = 10

	expiredIDs := make([]int64, 0, expiredRetry+expiredFailed)
	failedIDs := make([]int64, 0, expiredFailed)
	activeIDs := make([]int64, 0, active)

	for i := 0; i < expiredRetry; i++ {
		id := insertRunningTaskForDeadlockTest(
			t, env, name, 1, 3, -2,
		)
		expiredIDs = append(expiredIDs, id)
	}
	for i := 0; i < expiredFailed; i++ {
		id := insertRunningTaskForDeadlockTest(
			t, env, name, 3, 3, -2,
		)
		expiredIDs = append(expiredIDs, id)
		failedIDs = append(failedIDs, id)
	}
	for i := 0; i < active; i++ {
		id := insertRunningTaskForDeadlockTest(
			t, env, name, 1, 3, 30,
		)
		activeIDs = append(activeIDs, id)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(), 20*time.Second,
	)
	defer cancel()

	var failed, retried int64
	var recoveryErr error

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		failed, retried, recoveryErr = env.store.RecoverExpired(ctx)
	}()

	// 迟到的完成更新与 Recovery 竞争。
	var lateOK atomic.Int64
	var lateErr atomic.Int64
	for _, id := range expiredIDs {
		id := id
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := env.store.MarkCompleted(
				ctx, id, 1, "late-result",
			)
			if err != nil {
				lateErr.Add(1)
				t.Logf("late MarkCompleted task=%d error: %v", id, err)
			}
			if ok {
				lateOK.Add(1)
			}
		}()
	}
	for _, id := range activeIDs {
		id := id
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := env.store.MarkCompleted(
				ctx, id, 1, "active-done",
			)
			if err != nil {
				lateErr.Add(1)
				t.Logf("active MarkCompleted task=%d error: %v", id, err)
			}
			if !ok {
				t.Logf("active MarkCompleted task=%d unexpectedly stale", id)
			}
		}()
	}

	wg.Wait()

	if recoveryErr != nil {
		t.Fatalf("RecoverExpired error: %v", recoveryErr)
	}
	if lateErr.Load() != 0 {
		t.Fatalf("late completion returned errors: %d", lateErr.Load())
	}
	if lateOK.Load() != 0 {
		t.Fatalf("expired tasks were completed after lease expiry: %d", lateOK.Load())
	}
	if failed != expiredFailed || retried != expiredRetry {
		t.Fatalf(
			"RecoverExpired counts: failed=%d want=%d, retried=%d want=%d",
			failed, expiredFailed, retried, expiredRetry,
		)
	}

	var pending, failedState, completedState int
	if err := env.db.QueryRow(`
		SELECT
			COUNT(CASE WHEN status = 'pending' THEN 1 END),
			COUNT(CASE WHEN status = 'failed' THEN 1 END),
			COUNT(CASE WHEN status = 'completed' THEN 1 END)
		FROM tasks WHERE name = ?
	`, name).Scan(&pending, &failedState, &completedState); err != nil {
		t.Fatalf("query states: %v", err)
	}
	if pending != expiredRetry || failedState != expiredFailed || completedState != active {
		t.Fatalf(
			"unexpected states: pending=%d failed=%d completed=%d",
			pending, failedState, completedState,
		)
	}

	var lateResult int
	if err := env.db.QueryRow(`
		SELECT COUNT(*)
		FROM tasks
		WHERE name = ? AND status = 'pending' AND result IS NOT NULL
	`, name).Scan(&lateResult); err != nil {
		t.Fatalf("query late result: %v", err)
	}
	if lateResult != 0 {
		t.Fatalf("pending tasks must not have late results: %d", lateResult)
	}

	var missingNextRun int
	if err := env.db.QueryRow(`
		SELECT COUNT(*)
		FROM tasks
		WHERE name = ? AND status = 'pending' AND next_run_at IS NULL
	`, name).Scan(&missingNextRun); err != nil {
		t.Fatalf("query next_run_at: %v", err)
	}
	if missingNextRun != 0 {
		t.Fatalf("pending recovered tasks missing next_run_at: %d", missingNextRun)
	}
}

// TestRecoverySkipsActiveTasks 确认新路径不会把租约仍有效的任务
// 误判为过期（避免多余的 pending 更新）。
func TestRecoverySkipsActiveTasks(t *testing.T) {
	env := newTestEnv(t)

	name := fmt.Sprintf("deadlock-active-%d", time.Now().UnixNano())
	cleanupDeadlockTestTasks(t, env, name)

	id := insertRunningTaskForDeadlockTest(t, env, name, 1, 3, 30)

	ctx, cancel := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancel()

	if _, _, err := env.store.RecoverExpired(ctx); err != nil {
		t.Fatalf("RecoverExpired: %v", err)
	}

	var status string
	var result sql.NullString
	var leaseExpires sql.NullTime
	if err := env.db.QueryRow(`
		SELECT status, result, lease_expires_at
		FROM tasks WHERE id = ?
	`, id).Scan(&status, &result, &leaseExpires); err != nil {
		t.Fatalf("query task: %v", err)
	}
	if status != "running" || result.Valid || !leaseExpires.Valid {
		t.Fatalf(
			"active task changed: status=%s result=%v lease=%v",
			status, result, leaseExpires,
		)
	}
}
