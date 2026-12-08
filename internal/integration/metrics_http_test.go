package integration

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"taskflow/internal/httpapi"
	"taskflow/internal/metrics"
)

// 验证 HTTP 指标使用 Gin 路由模板，而不是原始 URL / task_id。
func TestHTTPMetricsUseRouteTemplate(t *testing.T) {
	env := newTestEnv(t)

	m := metrics.New()
	srv := httptest.NewServer(
		httpapi.New(
			env.store,
			httpapi.WithMetrics(m),
		).Routes(),
	)
	t.Cleanup(srv.Close)

	// 200
	resp, err := testHTTPClient.Get(srv.URL + "/tasks")
	if err != nil {
		t.Fatalf("GET /tasks 失败: %v", err)
	}
	resp.Body.Close()

	// 404（单任务路由存在，但记录不在这条 URL 上）
	resp, err = testHTTPClient.Get(
		srv.URL + "/tasks/9223372036854775807",
	)
	if err != nil {
		t.Fatalf("GET /tasks/:id 失败: %v", err)
	}
	resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("期望 404，实际 %d", resp.StatusCode)
	}

	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("gather 失败: %v", err)
	}

	var httpFamily bool
	seenList := false
	seenDetail := false

	for _, family := range families {
		if family.GetName() != "taskflow_http_requests_total" {
			continue
		}
		httpFamily = true

		for _, metric := range family.Metric {
			labelSet := make(map[string]string)
			for _, label := range metric.GetLabel() {
				labelSet[label.GetName()] = label.GetValue()
			}

			if _, ok := labelSet["task_id"]; ok {
				t.Fatal("HTTP 指标包含 task_id label")
			}

			if labelSet["route"] == "/tasks" &&
				labelSet["method"] == "GET" &&
				labelSet["status"] == "200" &&
				metric.GetCounter().GetValue() >= 1 {
				seenList = true
			}

			if labelSet["route"] == "/tasks/:id" &&
				labelSet["status"] == "404" &&
				metric.GetCounter().GetValue() >= 1 {
				seenDetail = true
			}
		}
	}

	if !httpFamily {
		t.Fatal("未找到 taskflow_http_requests_total")
	}
	if !seenList {
		t.Fatal("缺少 route=\"/tasks\" status=200 的样本")
	}
	if !seenDetail {
		t.Fatal("缺少 route=\"/tasks/:id\" status=404 的样本")
	}
}
