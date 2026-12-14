package integration

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"taskflow/internal/task"
)

// doHTTPRequest 发送任意 HTTP 请求，返回状态码、响应头与响应体。
func doHTTPRequest(
	t *testing.T,
	method string,
	url string,
	key string,
	body string,
) (int, http.Header, string) {
	t.Helper()

	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}

	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("构造请求失败: %v", err)
	}

	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	applyTestCookie(req)

	resp, err := testHTTPClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s 失败: %v", method, url, err)
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("读取响应失败: %v", err)
	}

	return resp.StatusCode, resp.Header, string(data)
}

// Gin 迁移后保持原有 HTTP 契约。
func TestHTTPContractAfterGinMigration(t *testing.T) {
	env := newTestEnv(t)
	srv := newTestServer(t, env)
	base := srv.URL

	key := uniqueKey(t)
	name := uniqueName(t)
	cleanupTasksByName(t, env, name)

	body := createBody(name, "1000")

	// 1. 首次创建：201
	status, _, raw := doHTTPRequest(
		t, http.MethodPost, base+"/tasks", key, body,
	)
	if status != http.StatusCreated {
		t.Fatalf("首次创建期望 201，实际 %d: %s", status, raw)
	}

	var created task.Task
	if err := json.Unmarshal([]byte(raw), &created); err != nil {
		t.Fatalf("解析创建响应失败: %v", err)
	}
	if created.ID == 0 {
		t.Fatal("创建响应缺少 task id")
	}

	// 2. 相同 Key + 相同参数：200，同一 ID
	status, _, raw = doHTTPRequest(
		t, http.MethodPost, base+"/tasks", key, body,
	)
	if status != http.StatusOK {
		t.Fatalf("重复提交期望 200，实际 %d: %s", status, raw)
	}

	var duplicated task.Task
	if err := json.Unmarshal([]byte(raw), &duplicated); err != nil {
		t.Fatalf("解析重复响应失败: %v", err)
	}
	if duplicated.ID != created.ID {
		t.Fatalf(
			"期望同一 task_id=%d，实际 %d",
			created.ID, duplicated.ID,
		)
	}

	// 3. 相同 Key + 不同参数：422
	status, _, raw = doHTTPRequest(
		t, http.MethodPost, base+"/tasks", key,
		createBody(name, "2000"),
	)
	if status != http.StatusUnprocessableEntity {
		t.Fatalf("参数冲突期望 422，实际 %d: %s", status, raw)
	}

	// 4. 缺失 Idempotency-Key：400
	status, _, raw = doHTTPRequest(
		t, http.MethodPost, base+"/tasks", "",
		createBody(uniqueName(t), "1000"),
	)
	if status != http.StatusBadRequest {
		t.Fatalf("缺失 Key 期望 400，实际 %d: %s", status, raw)
	}

	// 5. 非法字符的 Key：400
	status, _, raw = doHTTPRequest(
		t, http.MethodPost, base+"/tasks", "bad key", body,
	)
	if status != http.StatusBadRequest {
		t.Fatalf("非法 Key 期望 400，实际 %d: %s", status, raw)
	}

	// 6. 非法 JSON：400
	status, _, raw = doHTTPRequest(
		t, http.MethodPost, base+"/tasks", uniqueKey(t),
		`{"name":`,
	)
	if status != http.StatusBadRequest {
		t.Fatalf("非法 JSON 期望 400，实际 %d: %s", status, raw)
	}

	// 7. GET 单个任务：200 + JSON 字段完整
	taskURL := base + "/tasks/" + strconv.FormatInt(created.ID, 10)

	status, header, raw := doHTTPRequest(
		t, http.MethodGet, taskURL, "", "",
	)
	if status != http.StatusOK {
		t.Fatalf("查询任务期望 200，实际 %d: %s", status, raw)
	}
	if ct := header.Get("Content-Type"); !strings.Contains(
		ct, "application/json",
	) {
		t.Fatalf("期望 JSON Content-Type，实际 %q", ct)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		t.Fatalf("解析任务响应失败: %v", err)
	}

	for _, field := range []string{
		"id",
		"name",
		"description",
		"status",
		"attempt",
		"max_attempts",
		"result",
	} {
		if _, ok := fields[field]; !ok {
			t.Fatalf("响应缺少字段 %q: %s", field, raw)
		}
	}

	// 8. GET 任务列表：200，包含刚创建的任务
	status, _, raw = doHTTPRequest(
		t, http.MethodGet, base+"/tasks", "", "",
	)
	if status != http.StatusOK {
		t.Fatalf("任务列表期望 200，实际 %d: %s", status, raw)
	}

	var list []task.Task
	if err := json.Unmarshal([]byte(raw), &list); err != nil {
		t.Fatalf("解析任务列表失败: %v", err)
	}

	found := false
	for _, item := range list {
		if item.ID == created.ID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("任务列表中没有 task_id=%d", created.ID)
	}

	// 9. 非法任务 ID：400
	for _, path := range []string{
		"/tasks/abc",
		"/tasks/0",
		"/tasks/-1",
		"/tasks/",
		"/tasks/1/abc",
	} {
		status, _, raw = doHTTPRequest(
			t, http.MethodGet, base+path, "", "",
		)
		if status != http.StatusBadRequest {
			t.Fatalf(
				"GET %s 期望 400，实际 %d: %s",
				path, status, raw,
			)
		}
	}

	// 10. 不存在的任务：404
	status, _, raw = doHTTPRequest(
		t, http.MethodGet,
		base+"/tasks/9223372036854775807", "", "",
	)
	if status != http.StatusNotFound {
		t.Fatalf("不存在任务期望 404，实际 %d: %s", status, raw)
	}

	// 11. 未知路径：404
	status, _, raw = doHTTPRequest(
		t, http.MethodGet, base+"/nope", "", "",
	)
	if status != http.StatusNotFound {
		t.Fatalf("未知路径期望 404，实际 %d: %s", status, raw)
	}

	// 12. 不支持的方法：405 + Allow
	status, header, raw = doHTTPRequest(
		t, http.MethodPut, base+"/tasks", "", "",
	)
	if status != http.StatusMethodNotAllowed {
		t.Fatalf("PUT /tasks 期望 405，实际 %d: %s", status, raw)
	}
	if allow := header.Get("Allow"); allow != "GET, POST" {
		t.Fatalf("PUT /tasks Allow=%q，期望 %q", allow, "GET, POST")
	}

	status, header, raw = doHTTPRequest(
		t, http.MethodPost, taskURL, "", "",
	)
	if status != http.StatusMethodNotAllowed {
		t.Fatalf("POST /tasks/:id 期望 405，实际 %d: %s", status, raw)
	}
	if allow := header.Get("Allow"); allow != "GET" {
		t.Fatalf("POST /tasks/:id Allow=%q，期望 GET", allow)
	}

	// 13. /tasks/ 非 GET：仍为 405 + Allow: GET（保留原 ServeMux 行为）
	status, header, raw = doHTTPRequest(
		t, http.MethodPost, base+"/tasks/", "", "",
	)
	if status != http.StatusMethodNotAllowed {
		t.Fatalf("POST /tasks/ 期望 405，实际 %d: %s", status, raw)
	}
	if allow := header.Get("Allow"); allow != "GET" {
		t.Fatalf("POST /tasks/ Allow=%q，期望 GET", allow)
	}
}
