package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"taskflow/internal/task"
)

// TestDeepResearchRetryStoresArtifactReference 使用 Mock Runner 验证：
// 第一次执行失败后任务回到 pending，第二次 attempt 成功；
// MySQL result 只保存产物引用，不保存完整 Markdown。
func TestDeepResearchRetryStoresArtifactReference(t *testing.T) {
	env := newTestEnv(t)

	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available for mock runner integration test")
	}

	runner, err := filepath.Abs(
		filepath.Join("..", "..", "scripts", "mock_research_runner.py"),
	)
	if err != nil {
		t.Fatal(err)
	}

	reportsDir := t.TempDir()
	t.Setenv("MOCK_MODE", "attempt1_fail")

	svc := task.NewService(env.store)
	svc.SetInstanceID("deep-research-integration")
	svc.SetDeepResearch(task.DeepResearchConfig{
		PythonPath:  python,
		RunnerPath:  runner,
		WorkDir:     t.TempDir(),
		ReportsDir:  reportsDir,
		Timeout:     10 * time.Second,
		GracePeriod: 2 * time.Second,
	})

	description, _ := json.Marshal(map[string]string{
		"query":       "integration test query",
		"report_type": "research_report",
	})
	created, err := env.store.CreateTask(
		context.Background(),
		env.userID,
		"deep-research",
		string(description),
	)
	if err != nil {
		t.Fatalf("create task: %v", err)
	}
	cleanupTaskByID(t, env, created.ID)

	ctx, cancel := context.WithTimeout(
		context.Background(), 30*time.Second,
	)
	defer cancel()

	outcome, err := svc.ProcessByID(ctx, 1, created.ID)
	if err != nil {
		t.Fatalf("first attempt: %v", err)
	}
	if outcome != task.OutcomeRetryScheduled {
		t.Fatalf("first outcome=%v want retry", outcome)
	}

	var status string
	var attempt int
	var result sql.NullString
	if err := env.db.QueryRow(`
		SELECT status, attempt, result FROM tasks WHERE id = ?
	`, created.ID).Scan(&status, &attempt, &result); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || attempt != 1 || result.Valid {
		t.Fatalf(
			"after first attempt: status=%s attempt=%d result=%v",
			status, attempt, result,
		)
	}

	// 跳过指数退避等待。
	if _, err := env.db.Exec(`
		UPDATE tasks
		SET next_run_at = DATE_SUB(NOW(6), INTERVAL 1 SECOND)
		WHERE id = ?
	`, created.ID); err != nil {
		t.Fatal(err)
	}

	outcome, err = svc.ProcessByID(ctx, 2, created.ID)
	if err != nil {
		t.Fatalf("second attempt: %v", err)
	}
	if outcome != task.OutcomeCompleted {
		t.Fatalf("second outcome=%v want completed", outcome)
	}

	if err := env.db.QueryRow(`
		SELECT status, attempt, result FROM tasks WHERE id = ?
	`, created.ID).Scan(&status, &attempt, &result); err != nil {
		t.Fatal(err)
	}
	if status != "completed" || attempt != 2 || !result.Valid {
		t.Fatalf(
			"after second attempt: status=%s attempt=%d result=%v",
			status, attempt, result,
		)
	}

	var artifact struct {
		Status     string `json:"status"`
		ReportPath string `json:"report_path"`
		Bytes      int64  `json:"bytes"`
		SHA256     string `json:"sha256"`
	}
	if err := json.Unmarshal([]byte(result.String), &artifact); err != nil {
		t.Fatalf("result is not artifact JSON: %v", err)
	}
	if artifact.Status != "completed" ||
		artifact.ReportPath == "" ||
		artifact.Bytes == 0 ||
		artifact.SHA256 == "" {
		t.Fatalf("unexpected artifact: %+v", artifact)
	}
	if !strings.Contains(
		artifact.ReportPath,
		"task-"+strconv.FormatInt(created.ID, 10)+"-attempt-2.md",
	) {
		t.Fatalf("artifact path is not attempt 2: %s", artifact.ReportPath)
	}
	if strings.Contains(result.String, "# Mock Research Report") {
		t.Fatal("MySQL result contains the full Markdown report")
	}

	report, err := os.ReadFile(artifact.ReportPath)
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	if !strings.Contains(string(report), "integration test query") {
		t.Fatalf("unexpected report content: %q", report)
	}
	if len(result.String) > 2048 {
		t.Fatalf("result reference is unexpectedly large: %d bytes", len(result.String))
	}
}
