package integration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"taskflow/internal/httpapi"
)

func TestDashboardExecutionReportAndSummary(t *testing.T) {
	env := newTestEnv(t)

	name := uniqueName(t)
	taskID := createTaskFixture(t, env, name, `{"query":"dashboard test","report_type":"research_report"}`)

	reportsDir := t.TempDir()
	reportName := fmt.Sprintf("task-%d-attempt-1.md", taskID)
	reportBody := "# Dashboard test\n\nThis is a real file served through the API.\n"
	if err := os.WriteFile(
		filepath.Join(reportsDir, reportName),
		[]byte(reportBody),
		0o644,
	); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(reportBody))
	digest := hex.EncodeToString(sum[:])

	executionID := fmt.Sprintf("dr-dashboard-%d", time.Now().UnixNano())
	result := fmt.Sprintf(
		`{"status":"completed","execution_id":%q,"node_id":"node-1","report_path":%q,"report_type":"research_report","bytes":%d,"sha256":%q,"duration_ms":1200}`,
		executionID, reportName, len(reportBody), digest,
	)

	if _, err := env.db.Exec(`
		UPDATE tasks
		SET status = 'completed', attempt = 1, result = ?
		WHERE id = ?
	`, result, taskID); err != nil {
		t.Fatal(err)
	}

	if _, err := env.db.Exec(`
		INSERT INTO remote_executions (
			execution_id, task_id, node_id, query_hash, report_type,
			status, report_path, report_sha256, report_bytes
		) VALUES (?, ?, 'node-1', ?, 'research_report', 'completed', ?, ?, ?)
	`, executionID, taskID, digest, reportName, digest, len(reportBody)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = env.db.Exec(
			"DELETE FROM remote_executions WHERE task_id = ?", taskID,
		)
	})

	srv := httptest.NewServer(
		httpapi.New(
			env.store,
			httpapi.WithReportsDir(reportsDir),
		).Routes(),
	)
	t.Cleanup(srv.Close)

	executionURL := fmt.Sprintf("%s/tasks/%d/execution", srv.URL, taskID)
	status, _, raw := doHTTPRequest(t, http.MethodGet, executionURL, "", "")
	if status != http.StatusOK {
		t.Fatalf("execution status=%d body=%s", status, raw)
	}
	var execution struct {
		TaskID  int64 `json:"task_id"`
		Attempt int   `json:"attempt"`
		Remote  struct {
			ExecutionID string `json:"execution_id"`
			NodeID      string `json:"node_id"`
			Status      string `json:"status"`
			ReportPath  string `json:"report_path"`
			ReportBytes int64  `json:"report_bytes"`
		} `json:"remote_execution"`
	}
	if err := json.Unmarshal([]byte(raw), &execution); err != nil {
		t.Fatal(err)
	}
	if execution.TaskID != taskID ||
		execution.Attempt != 1 ||
		execution.Remote.ExecutionID != executionID ||
		execution.Remote.NodeID != "node-1" ||
		execution.Remote.Status != "completed" ||
		execution.Remote.ReportPath != reportName ||
		execution.Remote.ReportBytes != int64(len(reportBody)) {
		t.Fatalf("unexpected execution view: %+v", execution)
	}

	reportURL := fmt.Sprintf("%s/tasks/%d/report", srv.URL, taskID)
	status, header, raw := doHTTPRequest(t, http.MethodGet, reportURL, "", "")
	if status != http.StatusOK {
		t.Fatalf("report status=%d body=%s", status, raw)
	}
	if raw != reportBody {
		t.Fatalf("report body mismatch")
	}
	if ct := header.Get("Content-Type"); ct != "text/markdown; charset=utf-8" {
		t.Fatalf("report content-type=%q", ct)
	}

	status, _, raw = doHTTPRequest(
		t, http.MethodGet, srv.URL+"/system/summary", "", "",
	)
	if status != http.StatusOK {
		t.Fatalf("summary status=%d body=%s", status, raw)
	}
	var summary struct {
		Tasks map[string]int64 `json:"tasks"`
		Nodes []struct {
			NodeID string `json:"node_id"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal([]byte(raw), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Tasks["completed"] < 1 {
		t.Fatalf("summary did not count completed tasks: %s", raw)
	}
	if len(summary.Nodes) == 0 || summary.Nodes[0].NodeID != "node-1" {
		t.Fatalf("summary missing node: %s", raw)
	}

	status, _, raw = doHTTPRequest(
		t, http.MethodGet, srv.URL+"/system/metrics", "", "",
	)
	if status != http.StatusOK {
		t.Fatalf("metrics status=%d body=%s", status, raw)
	}
	var metrics struct {
		Available bool   `json:"available"`
		Error     string `json:"error"`
	}
	if err := json.Unmarshal([]byte(raw), &metrics); err != nil {
		t.Fatal(err)
	}
	if metrics.Available || metrics.Error == "" {
		t.Fatalf("metrics without Prometheus should be unavailable: %s", raw)
	}
}
