// Package httpapi 是 HTTP 接口层：
// 负责请求解析、参数校验与响应编码，业务操作委托给 store。
// 使用 Gin 作为路由与中间件框架，但服务仍由 cmd 中的 http.Server 托管。
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"taskflow/internal/auth"
	taskmetrics "taskflow/internal/metrics"
	"taskflow/internal/store"
	"taskflow/internal/task"
)

const (
	idempotencyKeyHeader = "Idempotency-Key"
	maxIdempotencyKeyLen = 128
)

// AuthConfig wires authentication, session cookies and rate limits into the
// HTTP layer. The zero value fails closed: protected routes return 503.
type AuthConfig struct {
	Service        *auth.Service
	Limiter        auth.Limiter
	CookieName     string
	CookieSecure   bool
	SessionTTL     time.Duration
	AllowedOrigins []string

	TaskRateLimitPerMinute         int
	DeepResearchRateLimitPerMinute int
	AuthIPRateLimitPerMinute       int
	AuthEmailRateLimitPerMinute    int
}

// Handler 持有 HTTP 层依赖。
type Handler struct {
	store         *store.Store
	metrics       *taskmetrics.Metrics
	reportsDir    string
	prometheusURL string
	httpClient    *http.Client
	authCfg       AuthConfig
}

// Option 用于按需注入 HTTP 层依赖。
type Option func(*Handler)

// WithMetrics 启用 HTTP 指标采集中间件。
func WithMetrics(m *taskmetrics.Metrics) Option {
	return func(h *Handler) {
		h.metrics = m
	}
}

// WithReportsDir 设置前端报告接口读取 Markdown 的根目录。
func WithReportsDir(dir string) Option {
	return func(h *Handler) {
		h.reportsDir = dir
	}
}

// WithPrometheusURL 设置系统指标代理目标。
func WithPrometheusURL(url string) Option {
	return func(h *Handler) {
		h.prometheusURL = strings.TrimRight(url, "/")
	}
}

// WithAuth enables the V3 authentication, session and rate-limit layer.
func WithAuth(cfg AuthConfig) Option {
	return func(h *Handler) {
		if cfg.CookieName == "" {
			cfg.CookieName = auth.DefaultSessionCookieName
		}
		if cfg.SessionTTL <= 0 {
			cfg.SessionTTL = 7 * 24 * time.Hour
		}
		h.authCfg = cfg
	}
}

// New 创建 HTTP Handler。
func New(st *store.Store, opts ...Option) *Handler {
	h := &Handler{
		store: st,
		httpClient: &http.Client{
			Timeout: 3 * time.Second,
		},
	}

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

	// Cookie-authenticated writes require a trusted Origin when a browser
	// supplies one. SameSite=Lax is the first line; this is the second.
	r.Use(h.verifyOrigin)

	// 保留原 ServeMux 行为：不做尾斜杠重定向。
	r.RedirectTrailingSlash = false
	r.HandleMethodNotAllowed = true

	// Public auth endpoints. Logout is idempotent without a session.
	r.POST("/auth/register", h.register)
	r.POST("/auth/login", h.login)
	r.POST("/auth/logout", h.logout)

	// Everything else requires a live server-side session. The middleware
	// fails closed (503) if auth was not configured for this process.
	protected := r.Group("/")
	protected.Use(h.requireAuth)

	protected.GET("/auth/me", h.me)
	protected.POST("/tasks", h.createTask)
	protected.GET("/tasks", h.listTasks)
	protected.GET("/tasks/:id", h.getTask)
	protected.GET("/tasks/:id/execution", h.getTaskExecution)
	protected.GET("/tasks/:id/report", h.getTaskReport)

	// Dashboard/system endpoints (read-only, authenticated).
	protected.GET("/system/summary", h.getSystemSummary)
	protected.GET("/system/metrics", h.getSystemMetrics)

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

	user := currentUser(c)
	if user == nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
		return
	}

	// 对规范化后的参数计算指纹，避免 JSON 字段顺序影响结果。
	requestHash := task.Fingerprint(req.Name, req.Description)

	// A replayed key returns the original task before consuming a new rate
	// limit slot. The unique index still handles concurrent first submits.
	existing, found, err := h.store.FindIdempotentTask(
		c.Request.Context(), user.ID, key, requestHash,
	)
	if err != nil {
		if errors.Is(err, store.ErrIdempotencyConflict) {
			c.String(
				http.StatusUnprocessableEntity,
				"Idempotency key reused with different request parameters",
			)
			return
		}
		log.Printf("Idempotency preflight failed: %v", err)
		c.String(http.StatusInternalServerError, "Database error")
		return
	}
	if found {
		c.JSON(http.StatusOK, existing)
		return
	}

	if !h.checkTaskRateLimit(c, user.ID, req.Name) {
		return
	}

	// 使用标准 context.Context，而不是 *gin.Context。
	t, created, err := h.store.CreateTaskIdempotent(
		c.Request.Context(),
		user.ID,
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
	user := currentUser(c)
	if user == nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
		return
	}

	tasks, err := h.store.ListTasks(
		c.Request.Context(), user.ID, 100,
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

	user := currentUser(c)
	if user == nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
		return
	}

	// 2. 查询数据库（只能读取自己的任务）
	t, err := h.store.GetTaskForUser(
		c.Request.Context(), user.ID, taskID,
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

// getTaskExecution returns the task state and its stable remote execution
// binding (execution_id, node, remote status, report metadata).
func (h *Handler) getTaskExecution(c *gin.Context) {
	taskID, ok := parseTaskID(c)
	if !ok {
		return
	}

	user := currentUser(c)
	if user == nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
		return
	}

	view, err := h.store.GetTaskExecution(
		c.Request.Context(), user.ID, taskID,
	)
	if errors.Is(err, store.ErrNotFound) {
		c.String(http.StatusNotFound, "Task not found")
		return
	}
	if err != nil {
		log.Printf("Get task execution failed: %v", err)
		c.String(http.StatusInternalServerError, "Database error")
		return
	}

	c.JSON(http.StatusOK, view)
}

// getTaskReport serves the Markdown artifact referenced by the task result.
// The result itself stays a small JSON reference in MySQL.
func (h *Handler) getTaskReport(c *gin.Context) {
	taskID, ok := parseTaskID(c)
	if !ok {
		return
	}

	user := currentUser(c)
	if user == nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
		return
	}

	// Ownership is checked before storage configuration so another user's
	// task is always 404, never a 503 that would confirm the task exists.
	t, err := h.store.GetTaskForUser(
		c.Request.Context(), user.ID, taskID,
	)
	if errors.Is(err, store.ErrNotFound) {
		c.String(http.StatusNotFound, "Task not found")
		return
	}
	if err != nil {
		c.String(http.StatusInternalServerError, "Database error")
		return
	}

	if h.reportsDir == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "report storage is not configured on this API instance",
		})
		return
	}

	if t.Result == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "task has no report yet"})
		return
	}

	var artifact struct {
		ReportPath string `json:"report_path"`
	}
	if err := json.Unmarshal([]byte(*t.Result), &artifact); err != nil ||
		artifact.ReportPath == "" {
		c.JSON(http.StatusNotFound, gin.H{"error": "task has no research artifact"})
		return
	}

	root, err := filepath.Abs(h.reportsDir)
	if err != nil {
		c.String(http.StatusInternalServerError, "Invalid report root")
		return
	}
	root = filepath.Clean(root)

	reportPath := artifact.ReportPath
	if !filepath.IsAbs(reportPath) {
		reportPath = filepath.Join(root, reportPath)
	}
	reportPath, err = filepath.Abs(reportPath)
	if err != nil {
		c.String(http.StatusBadRequest, "Invalid report path")
		return
	}
	reportPath = filepath.Clean(reportPath)

	if reportPath != root &&
		!strings.HasPrefix(reportPath, root+string(filepath.Separator)) {
		c.JSON(http.StatusForbidden, gin.H{"error": "report path escapes storage root"})
		return
	}

	info, err := os.Lstat(reportPath)
	if err != nil || !info.Mode().IsRegular() {
		c.JSON(http.StatusNotFound, gin.H{"error": "report file not found"})
		return
	}
	if info.Size() <= 0 || info.Size() > 8*1024*1024 {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "report file size is invalid"})
		return
	}

	data, err := os.ReadFile(reportPath)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "cannot read report"})
		return
	}

	c.Header("X-Content-Type-Options", "nosniff")
	c.Header("Content-Disposition", "inline; filename=\"report.md\"")
	c.Data(http.StatusOK, "text/markdown; charset=utf-8", data)
}

func (h *Handler) getSystemSummary(c *gin.Context) {
	user := currentUser(c)
	if user == nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
		return
	}

	summary, err := h.store.DashboardSummary(c.Request.Context(), user.ID)
	if err != nil {
		log.Printf("Dashboard summary failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "database error"})
		return
	}
	c.JSON(http.StatusOK, summary)
}

type systemMetrics struct {
	Available   bool      `json:"available"`
	TargetsUp   float64   `json:"targets_up"`
	ActiveTasks float64   `json:"active_tasks"`
	Completed1h float64   `json:"completed_1h"`
	Failed1h    float64   `json:"failed_1h"`
	Retries1h   float64   `json:"retries_1h"`
	Recovery1h  float64   `json:"recovery_1h"`
	HTTPRPS     float64   `json:"http_rps"`
	CheckedAt   time.Time `json:"checked_at"`
	Error       string    `json:"error,omitempty"`
}

func (h *Handler) getSystemMetrics(c *gin.Context) {
	result := systemMetrics{
		Available: false,
		CheckedAt: time.Now().UTC(),
	}

	if h.prometheusURL == "" {
		result.Error = "Prometheus is not configured on this API instance"
		c.JSON(http.StatusOK, result)
		return
	}

	queries := map[string]string{
		"targets_up":   `sum(up{job=~"taskflow-.*"})`,
		"active_tasks": `sum(taskflow_worker_active_tasks)`,
		"completed_1h": `sum(increase(taskflow_tasks_completed_total{outcome="success"}[1h]))`,
		"failed_1h":    `sum(increase(taskflow_tasks_completed_total{outcome="failed_permanently"}[1h]))`,
		"retries_1h":   `sum(increase(taskflow_task_retries_total[1h]))`,
		"recovery_1h":  `sum(increase(taskflow_recovery_total[1h]))`,
		"http_rps":     `sum(rate(taskflow_http_requests_total[5m]))`,
	}

	type queryResult struct {
		name  string
		value float64
		err   error
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()

	results := make(chan queryResult, len(queries))
	var wg sync.WaitGroup
	for name, query := range queries {
		wg.Add(1)
		go func(name, query string) {
			defer wg.Done()
			value, err := h.queryPrometheus(ctx, query)
			results <- queryResult{name: name, value: value, err: err}
		}(name, query)
	}
	wg.Wait()
	close(results)

	var failures []string
	success := 0
	for item := range results {
		if item.err != nil {
			failures = append(failures, item.name+": "+item.err.Error())
			continue
		}
		success++
		switch item.name {
		case "targets_up":
			result.TargetsUp = item.value
		case "active_tasks":
			result.ActiveTasks = item.value
		case "completed_1h":
			result.Completed1h = item.value
		case "failed_1h":
			result.Failed1h = item.value
		case "retries_1h":
			result.Retries1h = item.value
		case "recovery_1h":
			result.Recovery1h = item.value
		case "http_rps":
			result.HTTPRPS = item.value
		}
	}

	result.Available = success > 0
	if len(failures) > 0 {
		result.Error = strings.Join(failures, "; ")
	}

	c.JSON(http.StatusOK, result)
}

func (h *Handler) queryPrometheus(
	ctx context.Context,
	query string,
) (float64, error) {
	endpoint := h.prometheusURL + "/api/v1/query?query=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}

	resp, err := h.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		return 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("prometheus HTTP %d", resp.StatusCode)
	}

	var payload struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Value []json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return 0, err
	}
	if payload.Status != "success" {
		return 0, fmt.Errorf("%s", payload.Error)
	}
	if len(payload.Data.Result) == 0 ||
		len(payload.Data.Result[0].Value) < 2 {
		return 0, nil
	}

	var raw string
	if err := json.Unmarshal(payload.Data.Result[0].Value[1], &raw); err != nil {
		return 0, err
	}
	return strconv.ParseFloat(raw, 64)
}

func parseTaskID(c *gin.Context) (int64, bool) {
	taskID, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || taskID <= 0 {
		c.String(http.StatusBadRequest, "Invalid task ID")
		return 0, false
	}
	return taskID, true
}
