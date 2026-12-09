package task

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func deepResearchTestConfig(
	t *testing.T,
	reportsDir string,
) DeepResearchConfig {
	t.Helper()

	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available for mock runner tests")
	}

	runner, err := filepath.Abs(
		filepath.Join("..", "..", "scripts", "mock_research_runner.py"),
	)
	if err != nil {
		t.Fatalf("resolve mock runner: %v", err)
	}
	if _, err := os.Stat(runner); err != nil {
		t.Fatalf("mock runner missing: %v", err)
	}

	workDir := t.TempDir()

	return DeepResearchConfig{
		PythonPath:  python,
		RunnerPath:  runner,
		WorkDir:     workDir,
		ReportsDir:  reportsDir,
		Timeout:     10 * time.Second,
		GracePeriod: 2 * time.Second,
	}
}

func deepResearchTestTask(id int64, attempt int, query string) *Task {
	description, _ := json.Marshal(deepResearchDescription{
		Query:      query,
		ReportType: "research_report",
	})

	return &Task{
		ID:          id,
		Name:        "deep-research",
		Description: string(description),
		Attempt:     attempt,
		MaxAttempts: 3,
	}
}

func TestDeepResearchSuccessWritesAtomicReport(t *testing.T) {
	reportsDir := t.TempDir()
	t.Setenv("MOCK_MODE", "success")

	svc := NewService(nil)
	svc.SetDeepResearch(deepResearchTestConfig(t, reportsDir))

	value, err := svc.executeDeepResearch(
		context.Background(),
		deepResearchTestTask(101, 2, "test biomedical query"),
	)
	if err != nil {
		t.Fatalf("executeDeepResearch: %v", err)
	}

	var result deepResearchResult
	if err := json.Unmarshal([]byte(value), &result); err != nil {
		t.Fatalf("result is not JSON: %v", err)
	}

	resolvedReportsDir, err := filepath.EvalSymlinks(reportsDir)
	if err != nil {
		t.Fatal(err)
	}
	wantPath := filepath.Join(
		resolvedReportsDir, "task-101-attempt-2.md",
	)
	if result.ReportPath != wantPath {
		t.Fatalf("report path=%q want=%q", result.ReportPath, wantPath)
	}
	if result.Status != "completed" || result.Bytes == 0 ||
		result.SHA256 == "" {
		t.Fatalf("unexpected result: %+v", result)
	}
	if strings.Contains(value, "# Mock Research Report") {
		t.Fatal("task result must not contain the full Markdown report")
	}

	report, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatalf("read report: %v", err)
	}
	if !strings.Contains(string(report), "test biomedical query") {
		t.Fatalf("report content unexpected: %q", report)
	}

	entries, err := os.ReadDir(reportsDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.Contains(entry.Name(), ".tmp.") {
			t.Fatalf("temporary report file left behind: %s", entry.Name())
		}
	}
}

func TestDeepResearchRunnerFailures(t *testing.T) {
	cases := []struct {
		mode    string
		wantSub string
	}{
		{"fail", "runner error"},
		{"crash", "runner failed"},
		{"no_report", "missing"},
	}

	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			reportsDir := t.TempDir()
			t.Setenv("MOCK_MODE", tc.mode)

			svc := NewService(nil)
			svc.SetDeepResearch(deepResearchTestConfig(t, reportsDir))

			_, err := svc.executeDeepResearch(
				context.Background(),
				deepResearchTestTask(202, 1, "failure query"),
			)
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error %q does not contain %q", err, tc.wantSub)
			}
			if _, statErr := os.Stat(filepath.Join(
				reportsDir, "task-202-attempt-1.md",
			)); statErr == nil {
				t.Fatal("failed run must not create a final report")
			}
		})
	}
}

func TestDeepResearchTimeoutKillsProcessGroup(t *testing.T) {
	reportsDir := t.TempDir()
	marker := filepath.Join(t.TempDir(), "child-alive")
	pidFile := filepath.Join(t.TempDir(), "child.pid")

	t.Setenv("MOCK_MODE", "timeout")
	t.Setenv("MOCK_CHILD_MARKER", marker)
	t.Setenv("MOCK_CHILD_PID_FILE", pidFile)

	cfg := deepResearchTestConfig(t, reportsDir)
	cfg.Timeout = 800 * time.Millisecond
	cfg.GracePeriod = 200 * time.Millisecond

	svc := NewService(nil)
	svc.SetDeepResearch(cfg)

	started := time.Now()
	_, err := svc.executeDeepResearch(
		context.Background(),
		deepResearchTestTask(303, 1, "timeout query"),
	)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if !strings.Contains(err.Error(), "timeout/cancel") {
		t.Fatalf("unexpected error: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("timeout took too long: %s", elapsed)
	}

	// The mock child would create the marker after 2s if it survived.
	time.Sleep(2500 * time.Millisecond)
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("runner child survived timeout and wrote marker")
	}
}

func TestDeepResearchCancellationKillsProcessGroup(t *testing.T) {
	reportsDir := t.TempDir()
	marker := filepath.Join(t.TempDir(), "child-alive")

	t.Setenv("MOCK_MODE", "timeout")
	t.Setenv("MOCK_CHILD_MARKER", marker)
	t.Setenv("MOCK_CHILD_PID_FILE", "")

	cfg := deepResearchTestConfig(t, reportsDir)
	cfg.Timeout = 30 * time.Second
	cfg.GracePeriod = 300 * time.Millisecond

	svc := NewService(nil)
	svc.SetDeepResearch(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(700 * time.Millisecond)
		cancel()
	}()

	_, err := svc.executeDeepResearch(
		ctx,
		deepResearchTestTask(404, 1, "cancel query"),
	)
	if err == nil {
		t.Fatal("expected cancellation error")
	}
	if !strings.Contains(err.Error(), "timeout/cancel") {
		t.Fatalf("unexpected error: %v", err)
	}

	time.Sleep(2500 * time.Millisecond)
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("runner child survived cancellation and wrote marker")
	}
}

func TestDeepResearchOldAttemptCannotOverwriteNewAttempt(t *testing.T) {
	reportsDir := t.TempDir()
	t.Setenv("MOCK_MODE", "attempt1_slow")
	t.Setenv("MOCK_SLOW_SECONDS", "1")

	cfg := deepResearchTestConfig(t, reportsDir)
	cfg.Timeout = 10 * time.Second

	svc := NewService(nil)
	svc.SetDeepResearch(cfg)

	var oldValue string
	var oldErr error
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		oldValue, oldErr = svc.executeDeepResearch(
			context.Background(),
			deepResearchTestTask(505, 1, "old attempt query"),
		)
	}()

	time.Sleep(200 * time.Millisecond)

	newValue, err := svc.executeDeepResearch(
		context.Background(),
		deepResearchTestTask(505, 2, "new attempt query"),
	)
	if err != nil {
		t.Fatalf("new attempt: %v", err)
	}

	wg.Wait()
	if oldErr != nil {
		t.Fatalf("old attempt: %v", oldErr)
	}

	var oldResult, newResult deepResearchResult
	_ = json.Unmarshal([]byte(oldValue), &oldResult)
	if err := json.Unmarshal([]byte(newValue), &newResult); err != nil {
		t.Fatalf("new result: %v", err)
	}

	if !strings.HasSuffix(oldResult.ReportPath, "task-505-attempt-1.md") {
		t.Fatalf("old path=%q", oldResult.ReportPath)
	}
	if !strings.HasSuffix(newResult.ReportPath, "task-505-attempt-2.md") {
		t.Fatalf("new path=%q", newResult.ReportPath)
	}
	if oldResult.ReportPath == newResult.ReportPath {
		t.Fatal("attempts must use distinct report paths")
	}

	newReport, err := os.ReadFile(newResult.ReportPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(newReport), "attempt: 2") {
		t.Fatalf("new report was overwritten: %q", newReport)
	}
}

func TestDeepResearchDescriptionValidation(t *testing.T) {
	svc := NewService(nil)
	svc.SetDeepResearch(deepResearchTestConfig(t, t.TempDir()))

	cases := []string{
		`not json`,
		`{"query":""}`,
		`{"query":"ok","report_type":"unknown_type"}`,
	}

	for _, description := range cases {
		_, err := svc.executeDeepResearch(
			context.Background(),
			&Task{
				ID:          606,
				Name:        "deep-research",
				Description: description,
				Attempt:     1,
			},
		)
		if err == nil {
			t.Fatalf("expected error for %q", description)
		}
	}

	if _, err := svc.executeDeepResearch(
		context.Background(),
		&Task{
			ID:          606,
			Name:        "deep-research",
			Description: `{"query":"ok"}`,
			Attempt:     1,
		},
	); err != nil {
		// 需要一个可运行的 mock；此 case 只验证默认 report_type 能被接受，
		// 但 test env 未设置 MOCK_MODE，默认 success。
		t.Fatalf("default report_type rejected: %v", err)
	}
}
