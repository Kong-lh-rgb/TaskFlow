package integration

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"taskflow/internal/store"
	"taskflow/internal/task"
)

// TestBusinessIdempotencyCrashAfterCommitBeforeMarkCompleted 复现
// “积分事务已提交、任务完成状态尚未更新时 Worker 崩溃”的窗口：
//
//  1. Worker A 认领 add-points 任务并提交积分（100 -> 150）；
//  2. 不写 completed，直接让租约过期（模拟进程崩溃）；
//  3. Recovery 安排重试，Worker B 重新执行同一 task_id；
//  4. point_operations 的唯一键命中，第二次不再加积分。
//
// 验收：重试后余额仍是 150，而不是 200；业务操作只落一条。
func TestBusinessIdempotencyCrashAfterCommitBeforeMarkCompleted(
	t *testing.T,
) {
	env := newTestEnv(t)

	ctx, cancel := context.WithTimeout(
		context.Background(), 20*time.Second,
	)
	defer cancel()

	if err := env.store.EnsurePointSchema(ctx); err != nil {
		t.Fatalf("创建积分表失败: %v", err)
	}

	const (
		accountID int64 = 9001
		amount    int64 = 50
	)

	// 每个测试用独立账户，初始 100 分。
	if _, err := env.db.ExecContext(ctx, `
		INSERT INTO point_accounts (id, points)
		VALUES (?, 100)
		ON DUPLICATE KEY UPDATE
			points = VALUES(points),
			updated_at = NOW(6)
	`, accountID); err != nil {
		t.Fatalf("初始化积分账户失败: %v", err)
	}

	// 单个任务、初始 100 分、加 50。
	taskID := createTaskFixture(
		t, env, "add-points",
		fmt.Sprintf("%d:%d", accountID, amount),
	)

	t.Cleanup(func() {
		_, _ = env.db.Exec(
			"DELETE FROM point_operations WHERE task_id = ?", taskID,
		)
		_, _ = env.db.Exec(
			"DELETE FROM point_accounts WHERE id = ?", accountID,
		)
	})

	// ==============================
	// Worker A：认领 + 业务提交
	// ==============================
	claimed, err := env.store.ClaimTask(ctx, taskID, "test/w1")
	if err != nil {
		t.Fatalf("认领任务失败: %v", err)
	}
	if claimed == nil {
		t.Fatal("任务应可认领")
	}

	balance, applied, err := env.store.ApplyTaskPoints(
		ctx, taskID, accountID, amount,
	)
	if err != nil {
		t.Fatalf("第一次加积分失败: %v", err)
	}
	if !applied {
		t.Fatal("第一次执行应真正加积分")
	}
	if balance != 150 {
		t.Fatalf("第一次执行后余额 = %d, want 150", balance)
	}

	// 同一 task_id 但参数不同：必须报冲突，不能静默当成已执行。
	if _, _, err := env.store.ApplyTaskPoints(
		ctx, taskID, accountID, amount+1,
	); !errors.Is(err, store.ErrPointOperationConflict) {
		t.Fatalf("参数不一致的重复操作应返回冲突，got %v", err)
	}

	// ==============================
	// 模拟崩溃：业务已提交，但不写 completed
	// ==============================
	if _, err := env.db.ExecContext(ctx, `
		UPDATE tasks
		SET lease_expires_at = DATE_SUB(NOW(6), INTERVAL 1 SECOND)
		WHERE id = ?
	`, taskID); err != nil {
		t.Fatalf("模拟租约过期失败: %v", err)
	}

	failed, retried, err := env.store.RecoverExpired(ctx)
	if err != nil {
		t.Fatalf("Recovery 失败: %v", err)
	}
	if retried < 1 {
		t.Fatalf(
			"Recovery 应安排重试，failed=%d retried=%d",
			failed, retried,
		)
	}

	// 把重试时间提前到当前，避免测试等待退避。
	if _, err := env.db.ExecContext(ctx, `
		UPDATE tasks
		SET next_run_at = DATE_SUB(NOW(6), INTERVAL 1 SECOND)
		WHERE id = ?
	`, taskID); err != nil {
		t.Fatalf("提前重试时间失败: %v", err)
	}

	// ==============================
	// Worker B：Recovery 后重新执行
	// ==============================
	svc := task.NewServiceWithBusiness(env.store, env.store)

	outcome, err := svc.ProcessByID(ctx, 2, taskID)
	if err != nil {
		t.Fatalf("重试执行失败: %v", err)
	}
	if outcome != task.OutcomeCompleted {
		t.Fatalf("重试结果 = %v, want OutcomeCompleted", outcome)
	}

	// ==============================
	// 断言：业务只生效一次
	// ==============================
	var points int64
	if err := env.db.QueryRowContext(ctx, `
		SELECT points FROM point_accounts WHERE id = ?
	`, accountID).Scan(&points); err != nil {
		t.Fatalf("读取最终余额失败: %v", err)
	}
	if points != 150 {
		t.Fatalf(
			"重试后余额 = %d, want 150（不能变成 200）",
			points,
		)
	}

	var operationCount int
	if err := env.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM point_operations WHERE task_id = ?
	`, taskID).Scan(&operationCount); err != nil {
		t.Fatalf("统计业务操作失败: %v", err)
	}
	if operationCount != 1 {
		t.Fatalf(
			"point_operations 记录数 = %d, want 1",
			operationCount,
		)
	}

	var status string
	var attempt int
	var result string
	if err := env.db.QueryRowContext(ctx, `
		SELECT status, attempt, result FROM tasks WHERE id = ?
	`, taskID).Scan(&status, &attempt, &result); err != nil {
		t.Fatalf("读取任务终态失败: %v", err)
	}
	if status != "completed" {
		t.Fatalf("任务状态 = %q, want completed", status)
	}
	if attempt != 2 {
		t.Fatalf("attempt = %d, want 2（第一次崩溃 + 第二次重试）", attempt)
	}
	// 第二次执行命中幂等，必须明确标记 applied=false。
	if !strings.Contains(result, "applied=false") {
		t.Fatalf("重试结果应标记 applied=false，got %q", result)
	}
}
