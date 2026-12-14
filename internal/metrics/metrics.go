// Package metrics 定义 TaskFlow 的 Prometheus 指标。
//
// 每个进程创建自己的 Registry，不使用全局默认 Registry，
// 避免测试或多实例间重复注册；进程身份由 Prometheus target
// labels（instance / scrape target）区分。
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	// TaskTypeUnknown 用于收敛用户可控的任务名，避免高基数 label。
	TaskTypeUnknown = "unknown"

	// HTTPRouteUnmatched 用于 404/405 等没有 Gin 路由模板的请求。
	HTTPRouteUnmatched = "unmatched"
)

// knownTaskTypes 是允许出现在 metrics label 中的任务类型。
// 新增 Executor 时同步更新这里。
var knownTaskTypes = map[string]struct{}{
	"prime-count":   {},
	"add-points":    {},
	"sleep":         {},
	"deep-research": {},
}

// NormalizeTaskType 把任务名收敛到有限集合。
func NormalizeTaskType(name string) string {
	if _, ok := knownTaskTypes[name]; ok {
		return name
	}

	return TaskTypeUnknown
}

// Metrics 持有一个独立的 Prometheus Registry 与全部指标。
type Metrics struct {
	registry *prometheus.Registry

	tasksCompleted *prometheus.CounterVec
	taskDuration   *prometheus.HistogramVec
	activeTasks    prometheus.Gauge
	taskRetries    *prometheus.CounterVec
	recovery       *prometheus.CounterVec
	httpRequests   *prometheus.CounterVec
	redisUp        prometheus.Gauge
	redisErrors    prometheus.Counter
	rateLimited    *prometheus.CounterVec
}

// New 创建独立的指标集合与 Registry。
func New() *Metrics {
	reg := prometheus.NewRegistry()

	m := &Metrics{
		registry: reg,
		tasksCompleted: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "taskflow_tasks_completed_total",
				Help: "Task executions that reached a final outcome, by task_type and outcome.",
			},
			[]string{"task_type", "outcome"},
		),
		taskDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name: "taskflow_task_duration_seconds",
				Help: "Executor wall-clock duration per task attempt (execution only, not queue waiting).",
				Buckets: []float64{
					0.0025, 0.005, 0.01, 0.02, 0.05, 0.1,
					0.25, 0.5, 1, 1.5, 2, 2.5, 3, 5,
					10, 20, 30, 60, 120, 300,
				},
			},
			[]string{"task_type"},
		),
		activeTasks: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Name: "taskflow_worker_active_tasks",
				Help: "Tasks currently executing in this process (polling workers + consumers).",
			},
		),
		taskRetries: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "taskflow_task_retries_total",
				Help: "Task executions that scheduled a retry, by task_type.",
			},
			[]string{"task_type"},
		),
		recovery: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "taskflow_recovery_total",
				Help: "Expired tasks processed by Recovery, by outcome.",
			},
			[]string{"outcome"},
		),
		httpRequests: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "taskflow_http_requests_total",
				Help: "HTTP requests by method, Gin route template and status code.",
			},
			[]string{"method", "route", "status"},
		),
		redisUp: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "taskflow_api_redis_up",
			Help: "1 when the API instance's last Redis health check succeeded.",
		}),
		redisErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "taskflow_api_redis_errors_total",
			Help: "Redis command failures observed by the API instance.",
		}),
		rateLimited: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "taskflow_api_rate_limit_rejected_total",
				Help: "Requests rejected by a fixed-window rate limit, by scope.",
			},
			[]string{"scope"},
		),
	}

	reg.MustRegister(
		m.tasksCompleted,
		m.taskDuration,
		m.activeTasks,
		m.taskRetries,
		m.recovery,
		m.httpRequests,
		m.redisUp,
		m.redisErrors,
		m.rateLimited,
	)

	return m
}

// Registry 返回当前进程的 Registry（测试使用）。
func (m *Metrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.registry
}

// Handler 返回 /metrics 的 HTTP Handler。
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(
		m.registry,
		promhttp.HandlerOpts{},
	)
}

// ==============================
// 指标更新（nil-safe，失败不影响业务）
// ==============================

// TaskCompleted 记录一次任务执行的最终结果。
// outcome: success / retry_scheduled / failed_permanently / lease_lost。
func (m *Metrics) TaskCompleted(taskType, outcome string) {
	if m == nil {
		return
	}
	m.tasksCompleted.WithLabelValues(taskType, outcome).Inc()
}

// ObserveTaskDuration 记录 Executor 实际执行耗时。
func (m *Metrics) ObserveTaskDuration(
	taskType string,
	d time.Duration,
) {
	if m == nil {
		return
	}
	m.taskDuration.WithLabelValues(taskType).Observe(d.Seconds())
}

// TaskStarted 表示本进程开始执行一个任务。
func (m *Metrics) TaskStarted() {
	if m == nil {
		return
	}
	m.activeTasks.Inc()
}

// TaskFinished 表示本进程结束一个任务。
func (m *Metrics) TaskFinished() {
	if m == nil {
		return
	}
	m.activeTasks.Dec()
}

// TaskRetry 记录一次进入重试的调度。
func (m *Metrics) TaskRetry(taskType string) {
	if m == nil {
		return
	}
	m.taskRetries.WithLabelValues(taskType).Inc()
}

// Recovery 记录 Recovery 处理的任务数量。
func (m *Metrics) Recovery(outcome string, count int) {
	if m == nil || count <= 0 {
		return
	}
	m.recovery.WithLabelValues(outcome).Add(float64(count))
}

// ObserveHTTPRequest 记录 HTTP 请求。
func (m *Metrics) ObserveHTTPRequest(
	method string,
	route string,
	status string,
) {
	if m == nil {
		return
	}
	m.httpRequests.WithLabelValues(method, route, status).Inc()
}

// RedisUp records the latest Redis health state.
func (m *Metrics) RedisUp(up bool) {
	if m == nil {
		return
	}
	if up {
		m.redisUp.Set(1)
		return
	}
	m.redisUp.Set(0)
}

// RedisError counts a failed Redis operation.
func (m *Metrics) RedisError() {
	if m == nil {
		return
	}
	m.redisErrors.Inc()
}

// RateLimitRejected counts a 429, by scope (task / deep-research / auth).
func (m *Metrics) RateLimitRejected(scope string) {
	if m == nil {
		return
	}
	m.rateLimited.WithLabelValues(scope).Inc()
}
