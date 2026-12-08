// Package httpapi 是 HTTP 接口层：
// 负责请求解析、参数校验与响应编码，业务操作委托给 store。
package httpapi

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"

	"taskflow/internal/store"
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

// 创建任务
func (h *Handler) createTaskHandler(
	w http.ResponseWriter,
	r *http.Request,
) {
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

	t, err := h.store.CreateTask(
		r.Context(), req.Name, req.Description,
	)
	if err != nil {
		log.Printf("Create task failed: %v", err)
		http.Error(w, "Database error", http.StatusInternalServerError)
		return
	}

	log.Printf("Task %d created with outbox event", t.ID)

	writeJSON(w, http.StatusCreated, t)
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
