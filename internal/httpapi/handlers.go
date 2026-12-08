// Package httpapi 是 HTTP 接口层：
// 负责请求解析、参数校验与响应编码，业务操作委托给 store。
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"

	"taskflow/internal/store"
	"taskflow/internal/task"
)

const (
	idempotencyKeyHeader = "Idempotency-Key"
	maxIdempotencyKeyLen = 128
)

// Handler 持有 HTTP 层依赖。
type Handler struct {
	store *store.Store
}

// New 创建 HTTP Handler。
func New(st *store.Store) *Handler {
	return &Handler{store: st}
}

// Routes 返回注册好路由的 http.Handler。
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/tasks", h.tasksHandler)
	mux.HandleFunc("/tasks/", h.getTaskHandler)
	return mux
}

type createTaskRequest struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

// 路由分发
func (h *Handler) tasksHandler(
	w http.ResponseWriter,
	r *http.Request,
) {
	switch r.Method {
	case http.MethodPost:
		h.createTaskHandler(w, r)

	case http.MethodGet:
		h.listTasksHandler(w, r)

	default:
		w.Header().Set("Allow", "GET, POST")
		http.Error(
			w,
			"Method not allowed",
			http.StatusMethodNotAllowed,
		)
	}
}

// 创建任务（幂等）
func (h *Handler) createTaskHandler(
	w http.ResponseWriter,
	r *http.Request,
) {
	key := r.Header.Get(idempotencyKeyHeader)
	if err := validateIdempotencyKey(key); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var req createTaskRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		http.Error(w, "Task name is required", http.StatusBadRequest)
		return
	}

	// 对规范化后的参数计算指纹，避免 JSON 字段顺序影响结果。
	requestHash := task.Fingerprint(req.Name, req.Description)

	t, created, err := h.store.CreateTaskIdempotent(
		r.Context(),
		key,
		requestHash,
		req.Name,
		req.Description,
	)

	switch {
	case errors.Is(err, store.ErrIdempotencyConflict):
		http.Error(
			w,
			"Idempotency key reused with different request parameters",
			http.StatusUnprocessableEntity,
		)
		return

	case errors.Is(err, store.ErrRetryable),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, context.Canceled):
		// 锁等待超时、死锁或请求取消：不能误报成功
		log.Printf("Create task not committed: %v", err)
		http.Error(
			w,
			"Temporary database failure, please retry",
			http.StatusServiceUnavailable,
		)
		return

	case err != nil:
		log.Printf("Create task failed: %v", err)
		http.Error(w, "Database error", http.StatusInternalServerError)
		return
	}

	if !created {
		// 命中已提交的幂等记录：返回原任务
		log.Printf(
			"Task %d reused via Idempotency-Key", t.ID,
		)
		writeJSON(w, http.StatusOK, t)
		return
	}

	log.Printf("Task %d created with outbox event", t.ID)
	writeJSON(w, http.StatusCreated, t)
}

// validateIdempotencyKey 要求非空、长度受限、字符集安全。
func validateIdempotencyKey(key string) error {
	if key == "" {
		return fmt.Errorf("%s header is required", idempotencyKeyHeader)
	}

	if len(key) > maxIdempotencyKeyLen {
		return fmt.Errorf(
			"%s must be at most %d characters",
			idempotencyKeyHeader, maxIdempotencyKeyLen,
		)
	}

	for i := 0; i < len(key); i++ {
		c := key[i]

		isAlnum := (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9')

		if isAlnum || c == '-' || c == '_' ||
			c == '.' || c == ':' {
			continue
		}

		return fmt.Errorf(
			"%s contains invalid characters",
			idempotencyKeyHeader,
		)
	}

	return nil
}

// 查询任务列表
func (h *Handler) listTasksHandler(
	w http.ResponseWriter,
	r *http.Request,
) {
	tasks, err := h.store.ListTasks(r.Context(), 100)
	if err != nil {
		log.Println("Query failed:", err)
		http.Error(w, "Database error", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, tasks)
}

// 查询单个任务
func (h *Handler) getTaskHandler(
	w http.ResponseWriter,
	r *http.Request,
) {
	// 1. 只允许 GET
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// 2. 从 URL 中提取任务 ID
	idStr := strings.TrimPrefix(r.URL.Path, "/tasks/")

	// 防止 /tasks/ 或 /tasks/1/abc 这样的非法路径
	if idStr == "" || strings.Contains(idStr, "/") {
		http.Error(w, "Invalid task ID", http.StatusBadRequest)
		return
	}

	taskID, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil || taskID <= 0 {
		http.Error(w, "Invalid task ID", http.StatusBadRequest)
		return
	}

	// 3. 查询数据库
	t, err := h.store.GetTask(r.Context(), taskID)

	if errors.Is(err, store.ErrNotFound) {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	if err != nil {
		log.Printf("Get task failed: %v", err)
		http.Error(w, "Database error", http.StatusInternalServerError)
		return
	}

	// 4. 返回 JSON
	writeJSON(w, http.StatusOK, t)
}

// 返回 JSON
func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Println("JSON encode failed:", err)
	}
}
