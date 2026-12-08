// Package httpapi 是 HTTP 接口层：
// 负责请求解析、参数校验与响应编码，业务操作委托给 store。
// 使用 Gin 作为路由与中间件框架，但服务仍由 cmd 中的 http.Server 托管。
package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	taskmetrics "taskflow/internal/metrics"
	"taskflow/internal/store"
	"taskflow/internal/task"
)

const (
	idempotencyKeyHeader = "Idempotency-Key"
	maxIdempotencyKeyLen = 128
)

// Handler 持有 HTTP 层依赖。
type Handler struct {
	store   *store.Store
	metrics *taskmetrics.Metrics
}

// Option 用于按需注入 HTTP 层依赖。
type Option func(*Handler)

// WithMetrics 启用 HTTP 指标采集中间件。
func WithMetrics(m *taskmetrics.Metrics) Option {
	return func(h *Handler) {
		h.metrics = m
	}
}

// New 创建 HTTP Handler。
func New(st *store.Store, opts ...Option) *Handler {
	h := &Handler{store: st}

	for _, opt := range opts {
		opt(h)
	}

	return h
}

// Routes 返回注册好路由与中间件的 http.Handler。
//
// Gin 只负责路由和请求处理；监听、超时与优雅退出仍由
// cmd/taskflow 中的 http.Server 负责，因此这里不调用 Run()。
func (h *Handler) Routes() http.Handler {
	gin.SetMode(gin.ReleaseMode)

	r := gin.New()

	// Logger 只记录方法、路径、状态码、耗时等元数据，
	// 不记录请求体或请求头，避免泄漏 Idempotency-Key 等内容。
	r.Use(gin.Logger())

	// metrics 放在 Recovery 之前：panic 时先记 500 再交给 Recovery。
	if h.metrics != nil {
		r.Use(h.metricsMiddleware())
	}

	r.Use(gin.Recovery())

	// 保留原 ServeMux 行为：不做尾斜杠重定向。
	r.RedirectTrailingSlash = false
	r.HandleMethodNotAllowed = true

	r.POST("/tasks", h.createTask)
	r.GET("/tasks", h.listTasks)
	r.GET("/tasks/:id", h.getTask)

	// 路径存在但方法不支持 → 405，保留 Allow 头。
	r.NoMethod(func(c *gin.Context) {
		switch {
		case c.Request.URL.Path == "/tasks":
			c.Header("Allow", "GET, POST")
		case strings.HasPrefix(c.Request.URL.Path, "/tasks/"):
			c.Header("Allow", "GET")
		}

		c.String(
			http.StatusMethodNotAllowed,
			"Method not allowed",
		)
	})

	// 未匹配到路由 → 404。
	// 原 ServeMux 下 /tasks/、/tasks/1/abc 会进入单任务
	// Handler 并返回 400，这里保留该契约。
	r.NoRoute(func(c *gin.Context) {
		path := c.Request.URL.Path

		if strings.HasPrefix(path, "/tasks/") {
			if c.Request.Method == http.MethodGet {
				c.String(
					http.StatusBadRequest,
					"Invalid task ID",
				)
				return
			}

			c.Header("Allow", "GET")
			c.String(
				http.StatusMethodNotAllowed,
				"Method not allowed",
			)
			return
		}

		c.String(http.StatusNotFound, "404 page not found")
	})

	return r
}

// metricsMiddleware 记录 method / Gin 路由模板 / status。
// 不使用原始 URL，避免 task_id 等高基数 label。
func (h *Handler) metricsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			status := strconv.Itoa(c.Writer.Status())

			if r := recover(); r != nil {
				// 记 500 后继续向上抛，由 Recovery 生成响应。
				h.metrics.ObserveHTTPRequest(
					c.Request.Method,
					routeLabel(c),
					strconv.Itoa(
						http.StatusInternalServerError,
					),
				)
				panic(r)
			}

			h.metrics.ObserveHTTPRequest(
				c.Request.Method,
				routeLabel(c),
				status,
			)
		}()

		c.Next()
	}
}

func routeLabel(c *gin.Context) string {
	if route := c.FullPath(); route != "" {
		return route
	}

	return taskmetrics.HTTPRouteUnmatched
}

type createTaskRequest struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

// 创建任务（幂等）
func (h *Handler) createTask(c *gin.Context) {
	key := c.GetHeader(idempotencyKeyHeader)
	if err := validateIdempotencyKey(key); err != nil {
		c.String(http.StatusBadRequest, err.Error())
		return
	}

	var req createTaskRequest

	// Gin 的绑定基于 c.Request，错误信息不回显请求体。
	if err := c.ShouldBindJSON(&req); err != nil {
		c.String(http.StatusBadRequest, "Invalid JSON")
		return
	}

	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		c.String(
			http.StatusBadRequest,
			"Task name is required",
		)
		return
	}

	// 对规范化后的参数计算指纹，避免 JSON 字段顺序影响结果。
	requestHash := task.Fingerprint(req.Name, req.Description)

	// 使用标准 context.Context，而不是 *gin.Context。
	t, created, err := h.store.CreateTaskIdempotent(
		c.Request.Context(),
		key,
		requestHash,
		req.Name,
		req.Description,
	)

	switch {
	case errors.Is(err, store.ErrIdempotencyConflict):
		c.String(
			http.StatusUnprocessableEntity,
			"Idempotency key reused with different request parameters",
		)
		return

	case errors.Is(err, store.ErrRetryable),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, context.Canceled):
		// 锁等待超时、死锁或请求取消：不能误报成功
		log.Printf("Create task not committed: %v", err)
		c.String(
			http.StatusServiceUnavailable,
			"Temporary database failure, please retry",
		)
		return

	case err != nil:
		log.Printf("Create task failed: %v", err)
		c.String(
			http.StatusInternalServerError,
			"Database error",
		)
		return
	}

	if !created {
		// 命中已提交的幂等记录：返回原任务
		log.Printf(
			"Task %d reused via Idempotency-Key", t.ID,
		)
		c.JSON(http.StatusOK, t)
		return
	}

	log.Printf("Task %d created with outbox event", t.ID)
	c.JSON(http.StatusCreated, t)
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
func (h *Handler) listTasks(c *gin.Context) {
	tasks, err := h.store.ListTasks(
		c.Request.Context(), 100,
	)
	if err != nil {
		log.Println("Query failed:", err)
		c.String(
			http.StatusInternalServerError,
			"Database error",
		)
		return
	}

	c.JSON(http.StatusOK, tasks)
}

// 查询单个任务
func (h *Handler) getTask(c *gin.Context) {
	// 1. 解析并校验任务 ID
	taskID, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || taskID <= 0 {
		c.String(
			http.StatusBadRequest,
			"Invalid task ID",
		)
		return
	}

	// 2. 查询数据库
	t, err := h.store.GetTask(
		c.Request.Context(), taskID,
	)

	if errors.Is(err, store.ErrNotFound) {
		c.String(http.StatusNotFound, "Task not found")
		return
	}

	if err != nil {
		log.Printf("Get task failed: %v", err)
		c.String(
			http.StatusInternalServerError,
			"Database error",
		)
		return
	}

	// 3. 返回 JSON
	c.JSON(http.StatusOK, t)
}
