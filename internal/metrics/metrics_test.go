package metrics_test

import (
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"taskflow/internal/metrics"
)

func findFamily(
	t *testing.T,
	m *metrics.Metrics,
	name string,
) *dto.MetricFamily {
	t.Helper()

	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("gather 失败: %v", err)
	}

	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}

	t.Fatalf("未找到指标 %s", name)
	return nil
}

func labels(metric *dto.Metric) map[string]string {
	result := make(map[string]string)

	for _, label := range metric.GetLabel() {
		result[label.GetName()] = label.GetValue()
	}

	return result
}

// 每个 Metrics 使用独立 Registry，可重复创建。
func TestMetricsIndependentRegistries(t *testing.T) {
	m1 := metrics.New()
	m2 := metrics.New()

	m1.TaskCompleted("prime-count", "success")
	m2.TaskCompleted("add-points", "failed_permanently")

	fam1 := findFamily(t, m1, "taskflow_tasks_completed_total")
	fam2 := findFamily(t, m2, "taskflow_tasks_completed_total")

	if len(fam1.Metric) != 1 || len(fam2.Metric) != 1 {
		t.Fatalf(
			"期望各自 1 条样本，实际 %d / %d",
			len(fam1.Metric), len(fam2.Metric),
		)
	}

	if got := labels(fam1.Metric[0])["task_type"]; got != "prime-count" {
		t.Fatalf("m1 task_type=%q", got)
	}
	if got := labels(fam2.Metric[0])["task_type"]; got != "add-points" {
		t.Fatalf("m2 task_type=%q", got)
	}
}

func TestMetricsUpdates(t *testing.T) {
	m := metrics.New()

	// active tasks：+1 后 -1
	m.TaskStarted()
	family := findFamily(t, m, "taskflow_worker_active_tasks")
	if len(family.Metric) != 1 || family.Metric[0].GetGauge().GetValue() != 1 {
		t.Fatalf("active tasks 期望 1，实际 %v", family.Metric)
	}

	m.TaskFinished()
	family = findFamily(t, m, "taskflow_worker_active_tasks")
	if family.Metric[0].GetGauge().GetValue() != 0 {
		t.Fatalf("active tasks 期望 0")
	}

	// 任务结果 / 重试 / 耗时
	m.TaskCompleted("sleep", "success")
	m.TaskCompleted("sleep", "retry_scheduled")
	m.TaskRetry("sleep")
	m.ObserveTaskDuration("sleep", 1500*time.Millisecond)

	completed := findFamily(t, m, "taskflow_tasks_completed_total")
	if len(completed.Metric) != 2 {
		t.Fatalf("completed 期望 2 条，实际 %d", len(completed.Metric))
	}

	retries := findFamily(t, m, "taskflow_task_retries_total")
	if retries.Metric[0].GetCounter().GetValue() != 1 {
		t.Fatal("retries 期望 1")
	}

	duration := findFamily(t, m, "taskflow_task_duration_seconds")
	if duration.Metric[0].GetHistogram().GetSampleCount() != 1 {
		t.Fatal("histogram 期望 1 个样本")
	}

	// Recovery
	m.Recovery("retry_scheduled", 3)
	m.Recovery("error", 1)

	recovery := findFamily(t, m, "taskflow_recovery_total")
	if len(recovery.Metric) != 2 {
		t.Fatalf("recovery 期望 2 条，实际 %d", len(recovery.Metric))
	}

	// HTTP：只允许 method/route/status
	m.ObserveHTTPRequest("GET", "/tasks", "200")

	httpFamily := findFamily(t, m, "taskflow_http_requests_total")
	gotLabels := labels(httpFamily.Metric[0])

	for _, forbidden := range []string{
		"task_id", "instance_id", "request_id",
	} {
		if _, ok := gotLabels[forbidden]; ok {
			t.Fatalf("HTTP 指标不应包含 label %q", forbidden)
		}
	}

	if gotLabels["route"] != "/tasks" ||
		gotLabels["status"] != "200" {
		t.Fatalf("HTTP labels=%v", gotLabels)
	}
}

func TestNormalizeTaskType(t *testing.T) {
	tests := map[string]string{
		"prime-count":       "prime-count",
		"add-points":        "add-points",
		"sleep":             "sleep",
		"user-controlled-x": metrics.TaskTypeUnknown,
		"":                  metrics.TaskTypeUnknown,
	}

	for input, want := range tests {
		if got := metrics.NormalizeTaskType(input); got != want {
			t.Fatalf(
				"NormalizeTaskType(%q)=%q, want %q",
				input, got, want,
			)
		}
	}
}

// nil 指标不应 panic，也不影响业务。
func TestNilMetricsSafe(t *testing.T) {
	var m *metrics.Metrics

	m.TaskStarted()
	m.TaskFinished()
	m.TaskCompleted("sleep", "success")
	m.ObserveTaskDuration("sleep", time.Second)
	m.TaskRetry("sleep")
	m.Recovery("error", 1)
	m.ObserveHTTPRequest("GET", "/tasks", "200")
}
