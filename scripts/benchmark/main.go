// Command benchmark 是 TaskFlow 的独立压测客户端。
//
// 它做三件事：
//  1. 以受控速率并发提交带唯一 Idempotency-Key 的任务；
//  2. 通过数据库状态变更日志跟踪每个任务直到终态；
//  3. 从 Prometheus 原始直方图/计数器计算 Executor 延迟与指标增量。
//
// 压测客户端运行在 Compose 网络内，直接连接 mysql 服务；不依赖 HTTP
// 轮询来判定完成，避免查询本身成为瓶颈或污染延迟测量。
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	triggerInsert = "bench_tasks_ai"
	triggerUpdate = "bench_tasks_au"
)

type options struct {
	api               string
	mysqlHost         string
	mysqlPort         string
	mysqlUser         string
	mysqlPassword     string
	mysqlDB           string
	tasks             int
	offeredRate       float64
	submitConcurrency int
	taskType          string
	description       string
	timeout           time.Duration
	pollInterval      time.Duration
	promURL           string
	outDir            string
	runID             string
	workers           int
	startSettle       time.Duration
	endSettle         time.Duration
	skipMetrics       bool
}

func main() {
	cfg := parseFlags()

	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() options {
	var o options

	flag.StringVar(&o.api, "api", "http://api:8081", "TaskFlow API base URL")
	flag.StringVar(&o.mysqlHost, "mysql-host", "mysql", "MySQL host")
	flag.StringVar(&o.mysqlPort, "mysql-port", "3306", "MySQL port")
	flag.StringVar(&o.mysqlUser, "mysql-user", "", "MySQL user")
	flag.StringVar(&o.mysqlPassword, "mysql-password", "", "MySQL password")
	flag.StringVar(&o.mysqlDB, "mysql-db", "taskflow", "MySQL database")
	flag.IntVar(&o.tasks, "tasks", 1000, "number of logical tasks to submit")
	flag.Float64Var(&o.offeredRate, "rate", 0, "offered submission rate (tasks/s); 0 = as fast as concurrency allows")
	flag.IntVar(&o.submitConcurrency, "submit-concurrency", 64, "max concurrent HTTP submissions")
	flag.StringVar(&o.taskType, "task-type", "prime-count", "task type (prime-count|sleep)")
	flag.StringVar(&o.description, "description", "100000", "task description/parameter")
	flag.DurationVar(&o.timeout, "timeout", 8*time.Minute, "max time to wait for all tasks to finish")
	flag.DurationVar(&o.pollInterval, "poll-interval", 300*time.Millisecond, "DB completion poll interval")
	flag.StringVar(&o.promURL, "prometheus", "http://prometheus:9090", "Prometheus base URL")
	flag.StringVar(&o.outDir, "out-dir", "bench-results/run", "output directory")
	flag.StringVar(&o.runID, "run-id", "", "run identifier (default: timestamp)")
	flag.IntVar(&o.workers, "workers", 0, "worker replica count (label only)")
	flag.DurationVar(&o.startSettle, "start-settle", 0, "sleep before the start metric snapshot")
	flag.DurationVar(&o.endSettle, "end-settle", 7*time.Second, "wait for a Prometheus scrape after completion")
	flag.BoolVar(&o.skipMetrics, "skip-metrics", false, "skip Prometheus snapshots (warmup only)")
	flag.Parse()

	if o.runID == "" {
		o.runID = "bench-" + time.Now().UTC().Format("20060102T150405Z")
	}

	return o
}

func run(o options) error {
	if o.tasks <= 0 {
		return errors.New("tasks must be > 0")
	}
	if o.submitConcurrency <= 0 {
		return errors.New("submit-concurrency must be > 0")
	}
	if o.taskType != "prime-count" && o.taskType != "sleep" {
		return fmt.Errorf("unsupported task-type %q", o.taskType)
	}
	if o.workers != 0 {
		fmt.Fprintf(os.Stderr, "[bench] run=%s workers=%d type=%s tasks=%d rate=%.2f conc=%d\n",
			o.runID, o.workers, o.taskType, o.tasks, o.offeredRate, o.submitConcurrency)
	} else {
		fmt.Fprintf(os.Stderr, "[bench] run=%s type=%s tasks=%d rate=%.2f conc=%d\n",
			o.runID, o.taskType, o.tasks, o.offeredRate, o.submitConcurrency)
	}

	if err := os.MkdirAll(o.outDir, 0o755); err != nil {
		return fmt.Errorf("create out dir: %w", err)
	}

	db, err := openDB(o)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := checkInstrumentation(db); err != nil {
		return err
	}

	p := newPromClient(o.promURL)

	if o.startSettle > 0 {
		fmt.Fprintf(os.Stderr, "[bench] start settle %s\n", o.startSettle)
		time.Sleep(o.startSettle)
	}

	measurementStart := time.Now().UTC()

	var startSnap *metricsSnapshot
	if !o.skipMetrics {
		snap, err := p.snapshot(o.taskType)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[bench] WARN start snapshot: %v\n", err)
		} else {
			startSnap = snap
		}
	}

	active := newActiveSampler(p)
	if !o.skipMetrics {
		active.start()
	}

	subs := submitTasks(o)

	submission := summarizeSubmissions(subs, measurementStart)

	ids := make([]int64, 0, len(subs))
	for _, s := range subs {
		if s.TaskID > 0 {
			ids = append(ids, s.TaskID)
		}
	}

	var wait waitResult
	if len(ids) > 0 {
		wait = waitForCompletion(db, ids, o.pollInterval, o.timeout)
	} else {
		fmt.Fprintln(os.Stderr, "[bench] no task IDs were created; skipping completion wait")
	}

	if o.endSettle > 0 {
		time.Sleep(o.endSettle)
	}

	var endSnap *metricsSnapshot
	if !o.skipMetrics {
		snap, err := p.snapshot(o.taskType)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[bench] WARN end snapshot: %v\n", err)
		} else {
			endSnap = snap
		}
	}

	activeSamples := active.stop()

	records, err := loadRecords(db, ids)
	if err != nil {
		return fmt.Errorf("load task records: %w", err)
	}

	summary := buildSummary(o, subs, submission, wait, records, startSnap, endSnap, activeSamples, measurementStart)
	summary.Warnings = append(summary.Warnings, checkConsistency(summary)...)

	if err := writeOutputs(o, summary, records, startSnap, endSnap); err != nil {
		return err
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(summary); err != nil {
		return err
	}

	return nil
}

func openDB(o options) (*sql.DB, error) {
	mc := mysql.NewConfig()
	mc.User = o.mysqlUser
	mc.Passwd = o.mysqlPassword
	mc.Net = "tcp"
	mc.Addr = net.JoinHostPort(o.mysqlHost, o.mysqlPort)
	mc.DBName = o.mysqlDB
	mc.ParseTime = true
	mc.Loc = time.UTC
	mc.Params = map[string]string{"charset": "utf8mb4"}
	mc.Timeout = 5 * time.Second
	mc.ReadTimeout = 10 * time.Second
	mc.WriteTimeout = 10 * time.Second

	db, err := sql.Open("mysql", mc.FormatDSN())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("connect MySQL: %w", err)
	}

	return db, nil
}

// checkInstrumentation 确认压测状态变更表与触发器存在。
// 触发器是只读观测设施，不参与任务调度逻辑。
func checkInstrumentation(db *sql.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var tableCount int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM information_schema.tables
		WHERE table_schema = DATABASE()
		  AND table_name = 'bench_task_transitions'
	`).Scan(&tableCount); err != nil {
		return err
	}
	if tableCount != 1 {
		return errors.New("bench_task_transitions is missing; run scripts/benchmark/sql/transitions.sql first")
	}

	for _, name := range []string{triggerInsert, triggerUpdate} {
		var n int
		if err := db.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM information_schema.triggers
			WHERE trigger_schema = DATABASE()
			  AND trigger_name = ?
		`, name).Scan(&n); err != nil {
			return err
		}
		if n != 1 {
			return fmt.Errorf("trigger %s is missing; run scripts/benchmark/sql/transitions.sql first", name)
		}
	}

	return nil
}

// ---------------------------------------------------------------------------
// HTTP 提交
// ---------------------------------------------------------------------------

type taskResponse struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Status      string `json:"status"`
}

type submissionResult struct {
	Index      int
	TaskID     int64
	HTTPStatus int
	Reused     bool
	SentAt     time.Time
	Latency    time.Duration
	Err        string
}

func submitTasks(o options) []submissionResult {
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          o.submitConcurrency * 2,
		MaxIdleConnsPerHost:   o.submitConcurrency * 2,
		MaxConnsPerHost:       o.submitConcurrency * 2,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   15 * time.Second,
	}
	defer transport.CloseIdleConnections()

	results := make([]submissionResult, o.tasks)
	start := time.Now()
	var next atomic.Int64
	var wg sync.WaitGroup

	for w := 0; w < o.submitConcurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for {
				i := int(next.Add(1)) - 1
				if i >= o.tasks {
					return
				}

				if o.offeredRate > 0 {
					target := start.Add(time.Duration(float64(i) / o.offeredRate * float64(time.Second)))
					if d := time.Until(target); d > 0 {
						time.Sleep(d)
					}
				}

				results[i] = submitOne(client, o, i)
			}
		}()
	}

	wg.Wait()

	// 以最后一次请求实际完成时间为提交结束时间。
	// submitOne 记录的是发送时间；这里用发送时间 + 延迟。
	end := start
	for _, r := range results {
		if r.SentAt.IsZero() {
			continue
		}
		finished := r.SentAt.Add(r.Latency)
		if finished.After(end) {
			end = finished
		}
	}

	fmt.Fprintf(os.Stderr, "[bench] submissions done in %s\n", end.Sub(start))

	return results
}

func submitOne(client *http.Client, o options, index int) submissionResult {
	key := idempotencyKey(o.runID, index)

	body, err := json.Marshal(map[string]string{
		"name":        o.taskType,
		"description": o.description,
	})
	if err != nil {
		return submissionResult{Index: index, Err: err.Error()}
	}

	req, err := http.NewRequest(
		http.MethodPost,
		strings.TrimRight(o.api, "/")+"/tasks",
		bytes.NewReader(body),
	)
	if err != nil {
		return submissionResult{Index: index, Err: err.Error()}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)

	sent := time.Now()
	resp, err := client.Do(req)
	latency := time.Since(sent)

	result := submissionResult{
		Index:   index,
		SentAt:  sent.UTC(),
		Latency: latency,
	}

	if err != nil {
		result.Err = err.Error()
		return result
	}
	defer resp.Body.Close()

	result.HTTPStatus = resp.StatusCode
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		result.Err = "read response: " + err.Error()
		return result
	}

	if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusOK {
		var t taskResponse
		if err := json.Unmarshal(respBody, &t); err != nil {
			result.Err = "decode response: " + err.Error()
			return result
		}
		result.TaskID = t.ID
		result.Reused = resp.StatusCode == http.StatusOK
		return result
	}

	result.Err = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, truncate(string(respBody), 200))
	return result
}

func idempotencyKey(runID string, index int) string {
	var b strings.Builder
	for _, r := range runID {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '-', r == '_', r == '.', r == ':':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}

	prefix := b.String()
	if len(prefix) > 64 {
		prefix = prefix[:64]
	}

	return fmt.Sprintf("%s-%06d", prefix, index)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// ---------------------------------------------------------------------------
// 完成等待与数据库记录
// ---------------------------------------------------------------------------

type waitResult struct {
	PollCount     int
	WaitDuration  time.Duration
	TimedOut      bool
	TerminalCount int
}

func waitForCompletion(db *sql.DB, ids []int64, interval, timeout time.Duration) waitResult {
	minID, maxID := ids[0], ids[0]
	for _, id := range ids {
		if id < minID {
			minID = id
		}
		if id > maxID {
			maxID = id
		}
	}

	want := len(ids)
	start := time.Now()
	deadline := start.Add(timeout)
	result := waitResult{}

	for {
		n, err := terminalCount(db, minID, maxID)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[bench] poll error: %v\n", err)
		} else {
			result.TerminalCount = n
			if n >= want {
				break
			}
		}

		if time.Now().After(deadline) {
			result.TimedOut = true
			break
		}

		result.PollCount++
		time.Sleep(interval)
	}

	result.WaitDuration = time.Since(start)
	fmt.Fprintf(os.Stderr, "[bench] completion wait: terminal=%d/%d polls=%d duration=%s timed_out=%t\n",
		result.TerminalCount, want, result.PollCount, result.WaitDuration, result.TimedOut)

	return result
}

func terminalCount(db *sql.DB, minID, maxID int64) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var n int
	err := db.QueryRowContext(ctx, `
		SELECT COUNT(DISTINCT task_id)
		FROM bench_task_transitions
		WHERE task_id BETWEEN ? AND ?
		  AND new_status IN ('completed', 'failed')
	`, minID, maxID).Scan(&n)

	return n, err
}

type transition struct {
	Status string
	At     time.Time
}

type taskRecord struct {
	TaskID      int64
	Status      string
	Attempt     int
	MaxAttempts int
	CreatedAt   time.Time
	CreatedFrom string
	StartedAt   time.Time
	FinishedAt  time.Time

	SubmitLatency time.Duration
	HTTPStatus    int
	SubmitError   string
}

func loadRecords(db *sql.DB, ids []int64) ([]taskRecord, error) {
	if len(ids) == 0 {
		return nil, nil
	}

	minID, maxID := ids[0], ids[0]
	for _, id := range ids {
		if id < minID {
			minID = id
		}
		if id > maxID {
			maxID = id
		}
	}

	transitions, err := loadTransitions(db, minID, maxID)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rows, err := db.QueryContext(ctx, `
		SELECT id, status, attempt, max_attempts, created_at
		FROM tasks
		WHERE id BETWEEN ? AND ?
		ORDER BY id
	`, minID, maxID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byID := make(map[int64]*taskRecord, len(ids))
	for rows.Next() {
		var r taskRecord
		if err := rows.Scan(&r.TaskID, &r.Status, &r.Attempt, &r.MaxAttempts, &r.CreatedAt); err != nil {
			return nil, err
		}
		r.CreatedAt = r.CreatedAt.UTC()
		byID[r.TaskID] = &r
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	records := make([]taskRecord, 0, len(ids))
	for _, id := range ids {
		r, ok := byID[id]
		if !ok {
			r = &taskRecord{TaskID: id, Status: "missing"}
		}

		applyTransitions(r, transitions[id])
		records = append(records, *r)
	}

	return records, nil
}

func loadTransitions(db *sql.DB, minID, maxID int64) (map[int64][]transition, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rows, err := db.QueryContext(ctx, `
		SELECT task_id, new_status, at
		FROM bench_task_transitions
		WHERE task_id BETWEEN ? AND ?
		ORDER BY task_id, id
	`, minID, maxID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[int64][]transition)
	for rows.Next() {
		var taskID int64
		var status string
		var at time.Time
		if err := rows.Scan(&taskID, &status, &at); err != nil {
			return nil, err
		}
		out[taskID] = append(out[taskID], transition{Status: status, At: at.UTC()})
	}

	return out, rows.Err()
}

func applyTransitions(r *taskRecord, ts []transition) {
	for _, tr := range ts {
		switch tr.Status {
		case "created":
			// 触发器写入的 NOW(6) 精度高于 tasks.created_at（秒）。
			// tasks.created_at 已预填，因此这里以触发器时间覆盖。
			if r.CreatedFrom != "trigger" || r.CreatedAt.IsZero() || tr.At.Before(r.CreatedAt) {
				r.CreatedAt = tr.At
				r.CreatedFrom = "trigger"
			}
		case "running":
			if r.StartedAt.IsZero() || tr.At.Before(r.StartedAt) {
				r.StartedAt = tr.At
			}
		case "completed", "failed":
			if r.FinishedAt.IsZero() || tr.At.After(r.FinishedAt) {
				r.FinishedAt = tr.At
			}
		}
	}

	if r.CreatedFrom == "" && !r.CreatedAt.IsZero() {
		r.CreatedFrom = "tasks.created_at(second)"
	}
}

// 把提交结果合并进记录；submission 与 tasks 的 ID 集合一致。
func mergeSubmissions(records []taskRecord, subs []submissionResult) []taskRecord {
	byID := make(map[int64]submissionResult, len(subs))
	for _, s := range subs {
		if s.TaskID > 0 {
			byID[s.TaskID] = s
		}
	}

	for i := range records {
		if s, ok := byID[records[i].TaskID]; ok {
			records[i].SubmitLatency = s.Latency
			records[i].HTTPStatus = s.HTTPStatus
			records[i].SubmitError = s.Err
		}
	}

	return records
}

// ---------------------------------------------------------------------------
// Prometheus
// ---------------------------------------------------------------------------

type promClient struct {
	base string
	http *http.Client
}

func newPromClient(base string) *promClient {
	return &promClient{
		base: strings.TrimRight(base, "/"),
		http: &http.Client{Timeout: 5 * time.Second},
	}
}

type promResult struct {
	Metric map[string]string
	Value  float64
}

func (p *promClient) instant(query string) ([]promResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	u := p.base + "/api/v1/query?query=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}

	resp, err := p.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("prometheus HTTP %d: %s", resp.StatusCode, truncate(string(body), 200))
	}

	var payload struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  []json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}
	if payload.Status != "success" {
		return nil, fmt.Errorf("prometheus query failed: %s", payload.Error)
	}

	out := make([]promResult, 0, len(payload.Data.Result))
	for _, item := range payload.Data.Result {
		if len(item.Value) != 2 {
			continue
		}
		var raw string
		if err := json.Unmarshal(item.Value[1], &raw); err != nil {
			continue
		}
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			continue
		}
		out = append(out, promResult{Metric: item.Metric, Value: v})
	}

	return out, nil
}

type metricsSnapshot struct {
	At                 time.Time
	HistogramByLE      map[string]float64
	HistogramSum       float64
	CompletedByOutcome map[string]float64
	Retries            float64
	HTTPByStatus       map[string]float64
	WorkerTargetsUp    float64
	AllTargetsUp       float64
}

func (p *promClient) snapshot(taskType string) (*metricsSnapshot, error) {
	s := &metricsSnapshot{
		At:                 time.Now().UTC(),
		HistogramByLE:      make(map[string]float64),
		CompletedByOutcome: make(map[string]float64),
		HTTPByStatus:       make(map[string]float64),
	}

	workerFilter := fmt.Sprintf(`and on (instance) (up{job="taskflow-worker"} == 1)`)

	histQuery := fmt.Sprintf(
		`sum by (le) (taskflow_task_duration_seconds_bucket{task_type=%q} %s)`,
		taskType, workerFilter,
	)
	results, err := p.instant(histQuery)
	if err != nil {
		return nil, fmt.Errorf("histogram buckets: %w", err)
	}
	for _, r := range results {
		s.HistogramByLE[r.Metric["le"]] = r.Value
	}

	sumQuery := fmt.Sprintf(
		`sum(taskflow_task_duration_seconds_sum{task_type=%q} %s)`,
		taskType, workerFilter,
	)
	if results, err := p.instant(sumQuery); err == nil {
		for _, r := range results {
			s.HistogramSum += r.Value
		}
	}

	completedQuery := fmt.Sprintf(
		`sum by (outcome) (taskflow_tasks_completed_total{task_type=%q} %s)`,
		taskType, workerFilter,
	)
	if results, err := p.instant(completedQuery); err == nil {
		for _, r := range results {
			s.CompletedByOutcome[r.Metric["outcome"]] += r.Value
		}
	}

	retriesQuery := fmt.Sprintf(
		`sum(taskflow_task_retries_total{task_type=%q} %s)`,
		taskType, workerFilter,
	)
	if results, err := p.instant(retriesQuery); err == nil {
		for _, r := range results {
			s.Retries += r.Value
		}
	}

	httpQuery := `sum by (status) (taskflow_http_requests_total and on (instance) (up{job="taskflow-api"} == 1))`
	if results, err := p.instant(httpQuery); err == nil {
		for _, r := range results {
			s.HTTPByStatus[r.Metric["status"]] += r.Value
		}
	}

	if results, err := p.instant(`sum(up{job="taskflow-worker"})`); err == nil {
		for _, r := range results {
			s.WorkerTargetsUp += r.Value
		}
	}
	if results, err := p.instant(`sum(up{job=~"taskflow-.*"})`); err == nil {
		for _, r := range results {
			s.AllTargetsUp += r.Value
		}
	}

	return s, nil
}

type activeSampler struct {
	p       *promClient
	stopCh  chan struct{}
	doneCh  chan struct{}
	mu      sync.Mutex
	max     float64
	samples []activeSample
	started time.Time
	stopped bool
}

type activeSample struct {
	At     time.Time `json:"at"`
	Active float64   `json:"active"`
}

func newActiveSampler(p *promClient) *activeSampler {
	return &activeSampler{
		p:      p,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
}

func (a *activeSampler) start() {
	a.started = time.Now().UTC()
	go func() {
		defer close(a.doneCh)

		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-a.stopCh:
				return
			case <-ticker.C:
				results, err := a.p.instant(
					`sum(taskflow_worker_active_tasks and on (instance) (up{job="taskflow-worker"} == 1))`,
				)
				if err != nil || len(results) == 0 {
					continue
				}

				v := results[0].Value
				a.mu.Lock()
				if v > a.max {
					a.max = v
				}
				a.samples = append(a.samples, activeSample{
					At:     time.Now().UTC(),
					Active: v,
				})
				a.mu.Unlock()
			}
		}
	}()
}

func (a *activeSampler) stop() []activeSample {
	if a.started.IsZero() {
		return nil
	}
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return a.samples
	}
	a.stopped = true
	a.mu.Unlock()

	close(a.stopCh)
	<-a.doneCh

	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]activeSample, len(a.samples))
	copy(out, a.samples)
	return out
}

func (a *activeSampler) maxActive() float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.max
}

// ---------------------------------------------------------------------------
// 统计与输出
// ---------------------------------------------------------------------------

type latencyStats struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
	Mean  float64 `json:"mean_ms"`
}

type submissionSummary struct {
	Attempted        int            `json:"attempted"`
	HTTP201          int            `json:"http_201"`
	HTTP200Reused    int            `json:"http_200_reused"`
	HTTPErrors       int            `json:"http_errors"`
	OtherHTTPStatus  map[string]int `json:"other_http_status,omitempty"`
	Errors           int            `json:"errors"`
	FirstSentAt      time.Time      `json:"first_sent_at"`
	LastFinishedAt   time.Time      `json:"last_finished_at"`
	DurationSec      float64        `json:"duration_sec"`
	ActualOfferedRPS float64        `json:"actual_offered_rps"`
	Latency          latencyStats   `json:"latency"`
}

type completionSummary struct {
	TasksSubmitted   int       `json:"tasks_submitted"`
	Completed        int       `json:"completed"`
	Failed           int       `json:"failed"`
	Missing          int       `json:"missing"`
	NotTerminal      int       `json:"not_terminal"`
	TimedOut         bool      `json:"timed_out"`
	FirstCreatedAt   time.Time `json:"first_created_at"`
	LastFinishedAt   time.Time `json:"last_finished_at"`
	DurationSec      float64   `json:"duration_sec"`
	ThroughputTPS    float64   `json:"throughput_tps"`
	ThroughputTPSP50 float64   `json:"throughput_tps_p50"`
	ThroughputTPSP95 float64   `json:"throughput_tps_p95"`
	TasksWithRetry   int       `json:"tasks_with_retry"`
	ExtraAttempts    int       `json:"extra_attempts"`
}

type executorSummary struct {
	Total    float64 `json:"total"`
	P50      float64 `json:"p50_ms"`
	P95      float64 `json:"p95_ms"`
	P99      float64 `json:"p99_ms"`
	Mean     float64 `json:"mean_ms"`
	Complete bool    `json:"quantile_estimate_complete"`
}

type promDeltaSummary struct {
	CompletedByOutcome map[string]float64 `json:"completed_by_outcome"`
	Retries            float64            `json:"retries"`
	HTTPByStatus       map[string]float64 `json:"http_by_status"`
	WorkerTargetsUp    float64            `json:"worker_targets_up_start"`
	AllTargetsUp       float64            `json:"all_targets_up_start"`
}

type summary struct {
	RunID       string    `json:"run_id"`
	TaskType    string    `json:"task_type"`
	Description string    `json:"description"`
	Workers     int       `json:"workers"`
	TasksTarget int       `json:"tasks_target"`
	OfferedRate float64   `json:"offered_rate"`
	SubmitConc  int       `json:"submit_concurrency"`
	TimeoutSec  float64   `json:"timeout_sec"`
	StartedAt   time.Time `json:"started_at"`
	EndedAt     time.Time `json:"ended_at"`

	Submission         submissionSummary `json:"submission"`
	Completion         completionSummary `json:"completion"`
	EndToEnd           latencyStats      `json:"end_to_end"`
	QueueWait          latencyStats      `json:"queue_wait"`
	ExecObserved       latencyStats      `json:"executor_observed"`
	ExecutorPrometheus executorSummary   `json:"executor_prometheus"`

	Prometheus    promDeltaSummary `json:"prometheus_delta"`
	ActiveMax     float64          `json:"active_tasks_max"`
	ActiveSamples []activeSample   `json:"active_samples,omitempty"`

	StartSnapshotAt *time.Time `json:"start_snapshot_at,omitempty"`
	EndSnapshotAt   *time.Time `json:"end_snapshot_at,omitempty"`

	Warnings []string `json:"warnings,omitempty"`
}

func summarizeSubmissions(subs []submissionResult, measurementStart time.Time) submissionSummary {
	s := submissionSummary{
		Attempted:       len(subs),
		OtherHTTPStatus: make(map[string]int),
	}

	latencies := make([]float64, 0, len(subs))
	first := time.Time{}
	last := time.Time{}

	for _, r := range subs {
		if r.HTTPStatus == http.StatusCreated {
			s.HTTP201++
		} else if r.HTTPStatus == http.StatusOK {
			s.HTTP200Reused++
		} else if r.HTTPStatus > 0 {
			s.HTTPErrors++
			s.OtherHTTPStatus[strconv.Itoa(r.HTTPStatus)]++
		}
		if r.Err != "" {
			s.Errors++
		}
		if r.SentAt.IsZero() {
			continue
		}
		if first.IsZero() || r.SentAt.Before(first) {
			first = r.SentAt
		}
		fin := r.SentAt.Add(r.Latency)
		if last.IsZero() || fin.After(last) {
			last = fin
		}
		latencies = append(latencies, float64(r.Latency.Microseconds())/1000.0)
	}

	if len(subs) == 0 {
		s.FirstSentAt = measurementStart
		s.LastFinishedAt = measurementStart
		return s
	}

	s.FirstSentAt = first
	s.LastFinishedAt = last
	s.DurationSec = last.Sub(first).Seconds()
	if s.DurationSec > 0 {
		s.ActualOfferedRPS = float64(s.HTTP201+s.HTTP200Reused) / s.DurationSec
	}
	s.Latency = statsFromValues(latencies)

	return s
}

func buildSummary(
	o options,
	subs []submissionResult,
	submission submissionSummary,
	wait waitResult,
	records []taskRecord,
	startSnap, endSnap *metricsSnapshot,
	activeSamples []activeSample,
	measurementStart time.Time,
) summary {
	records = mergeSubmissions(records, subs)

	s := summary{
		RunID:         o.runID,
		TaskType:      o.taskType,
		Description:   o.description,
		Workers:       o.workers,
		TasksTarget:   o.tasks,
		OfferedRate:   o.offeredRate,
		SubmitConc:    o.submitConcurrency,
		TimeoutSec:    o.timeout.Seconds(),
		StartedAt:     measurementStart,
		EndedAt:       time.Now().UTC(),
		Submission:    submission,
		ActiveMax:     0,
		ActiveSamples: activeSamples,
	}
	if startSnap != nil {
		at := startSnap.At
		s.StartSnapshotAt = &at
	}
	if endSnap != nil {
		at := endSnap.At
		s.EndSnapshotAt = &at
	}

	completed := make([]taskRecord, 0, len(records))
	e2e := make([]float64, 0, len(records))
	queue := make([]float64, 0, len(records))
	execObs := make([]float64, 0, len(records))

	firstCreated := time.Time{}
	lastFinished := time.Time{}
	finishTimes := make([]time.Time, 0, len(records))
	failed := 0
	missing := 0

	for _, r := range records {
		switch r.Status {
		case "completed":
			completed = append(completed, r)
		case "failed":
			failed++
		case "missing":
			missing++
		}

		if !r.CreatedAt.IsZero() && (firstCreated.IsZero() || r.CreatedAt.Before(firstCreated)) {
			firstCreated = r.CreatedAt
		}

		if r.Status == "completed" && !r.FinishedAt.IsZero() {
			if lastFinished.IsZero() || r.FinishedAt.After(lastFinished) {
				lastFinished = r.FinishedAt
			}
			finishTimes = append(finishTimes, r.FinishedAt)
		}

		if r.Status == "completed" && !r.CreatedAt.IsZero() && !r.FinishedAt.IsZero() {
			e2e = append(e2e, ms(r.FinishedAt.Sub(r.CreatedAt)))
		}
		if !r.StartedAt.IsZero() && !r.CreatedAt.IsZero() {
			queue = append(queue, ms(r.StartedAt.Sub(r.CreatedAt)))
		}
		if !r.StartedAt.IsZero() && !r.FinishedAt.IsZero() {
			execObs = append(execObs, ms(r.FinishedAt.Sub(r.StartedAt)))
		}
	}

	terminal := 0
	withRetry := 0
	extraAttempts := 0
	for _, r := range records {
		if r.Status == "completed" || r.Status == "failed" {
			terminal++
		}
		if r.Attempt > 1 {
			withRetry++
			extraAttempts += r.Attempt - 1
		}
	}

	c := completionSummary{
		TasksSubmitted: len(records),
		Completed:      len(completed),
		Failed:         failed,
		Missing:        missing,
		NotTerminal:    len(records) - terminal,
		TimedOut:       wait.TimedOut,
		FirstCreatedAt: firstCreated,
		LastFinishedAt: lastFinished,
		TasksWithRetry: withRetry,
		ExtraAttempts:  extraAttempts,
	}
	if !firstCreated.IsZero() && !lastFinished.IsZero() {
		c.DurationSec = lastFinished.Sub(firstCreated).Seconds()
		if c.DurationSec > 0 {
			c.ThroughputTPS = float64(len(completed)) / c.DurationSec
		}
	}
	if len(finishTimes) > 0 {
		sort.Slice(finishTimes, func(i, j int) bool { return finishTimes[i].Before(finishTimes[j]) })
		c.ThroughputTPSP50 = windowTPS(finishTimes, firstCreated, 0.50)
		c.ThroughputTPSP95 = windowTPS(finishTimes, firstCreated, 0.95)
	}
	s.Completion = c

	s.EndToEnd = statsFromValues(e2e)
	s.QueueWait = statsFromValues(queue)
	s.ExecObserved = statsFromValues(execObs)

	if startSnap != nil && endSnap != nil {
		hist := histogramDelta(startSnap.HistogramByLE, endSnap.HistogramByLE)
		total := hist["+Inf"]
		if total == 0 {
			// 有些客户端库可能不把 +Inf 作为 bucket 暴露；
			// 使用最大有限 bucket 作为总数。
			total = maxHistogramCount(hist)
		}
		s.ExecutorPrometheus = executorSummary{Total: total}
		if total > 0 {
			s.ExecutorPrometheus.P50 = histogramQuantile(hist, total, 0.50) * 1000
			s.ExecutorPrometheus.P95 = histogramQuantile(hist, total, 0.95) * 1000
			s.ExecutorPrometheus.P99 = histogramQuantile(hist, total, 0.99) * 1000
			sum := endSnap.HistogramSum - startSnap.HistogramSum
			if sum >= 0 {
				s.ExecutorPrometheus.Mean = sum / total * 1000
			}
			s.ExecutorPrometheus.Complete = hist["+Inf"] > 0
		}

		s.Prometheus.CompletedByOutcome = mapDelta(startSnap.CompletedByOutcome, endSnap.CompletedByOutcome)
		s.Prometheus.Retries = endSnap.Retries - startSnap.Retries
		s.Prometheus.HTTPByStatus = mapDelta(startSnap.HTTPByStatus, endSnap.HTTPByStatus)
		s.Prometheus.WorkerTargetsUp = startSnap.WorkerTargetsUp
		s.Prometheus.AllTargetsUp = startSnap.AllTargetsUp
	}

	if len(activeSamples) > 0 {
		maxActive := 0.0
		for _, x := range activeSamples {
			if x.Active > maxActive {
				maxActive = x.Active
			}
		}
		s.ActiveMax = maxActive
	}

	return s
}

func statsFromValues(values []float64) latencyStats {
	if len(values) == 0 {
		return latencyStats{}
	}

	sort.Float64s(values)
	sum := 0.0
	for _, v := range values {
		sum += v
	}

	return latencyStats{
		Count: len(values),
		P50:   percentile(values, 0.50),
		P95:   percentile(values, 0.95),
		P99:   percentile(values, 0.99),
		Max:   values[len(values)-1],
		Mean:  sum / float64(len(values)),
	}
}

func percentile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	pos := q * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	w := pos - float64(lo)
	return sorted[lo]*(1-w) + sorted[hi]*w
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000.0
}

// windowTPS 用“前 fraction 比例任务完成”的时间窗口计算吞吐，
// 避免个别租约回收/死锁造成的长尾把整组吞吐显著拉低。
func windowTPS(finishTimes []time.Time, firstCreated time.Time, fraction float64) float64 {
	if len(finishTimes) == 0 || firstCreated.IsZero() {
		return 0
	}
	k := int(math.Ceil(fraction * float64(len(finishTimes))))
	if k <= 0 {
		return 0
	}
	if k > len(finishTimes) {
		k = len(finishTimes)
	}
	duration := finishTimes[k-1].Sub(firstCreated).Seconds()
	if duration <= 0 {
		return 0
	}
	return float64(k) / duration
}

func mapDelta(a, b map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(b))
	for k, v := range b {
		out[k] = v - a[k]
	}
	return out
}

func histogramDelta(a, b map[string]float64) map[string]float64 {
	return mapDelta(a, b)
}

func maxHistogramCount(hist map[string]float64) float64 {
	max := 0.0
	for _, v := range hist {
		if v > max {
			max = v
		}
	}
	return max
}

// histogramQuantile 使用与 Prometheus histogram_quantile 相同的思想：
// 在桶内线性插值。桶边界来自 le 标签。
func histogramQuantile(hist map[string]float64, total, q float64) float64 {
	type bucket struct {
		upper float64
		cum   float64
		inf   bool
	}

	buckets := make([]bucket, 0, len(hist))
	for le, cum := range hist {
		if le == "+Inf" {
			buckets = append(buckets, bucket{upper: math.Inf(1), cum: cum, inf: true})
			continue
		}
		upper, err := strconv.ParseFloat(le, 64)
		if err != nil {
			continue
		}
		buckets = append(buckets, bucket{upper: upper, cum: cum})
	}

	sort.Slice(buckets, func(i, j int) bool {
		if buckets[i].inf {
			return false
		}
		if buckets[j].inf {
			return true
		}
		return buckets[i].upper < buckets[j].upper
	})

	rank := q * total
	prevUpper := 0.0
	prevCum := 0.0

	for _, b := range buckets {
		if b.cum >= rank {
			if b.inf {
				return prevUpper
			}
			width := b.upper - prevUpper
			count := b.cum - prevCum
			if count <= 0 {
				return b.upper
			}
			return prevUpper + width*(rank-prevCum)/count
		}
		prevUpper = b.upper
		prevCum = b.cum
	}

	return prevUpper
}

func checkConsistency(s summary) []string {
	var warnings []string

	if s.Completion.TasksSubmitted > 0 && s.Completion.Completed+s.Completion.Failed < s.Completion.TasksSubmitted {
		warnings = append(warnings, fmt.Sprintf(
			"only %d/%d tasks reached a terminal state",
			s.Completion.Completed+s.Completion.Failed, s.Completion.TasksSubmitted,
		))
	}

	for outcome, v := range s.Prometheus.CompletedByOutcome {
		if v < 0 {
			warnings = append(warnings, fmt.Sprintf("negative Prometheus delta for outcome=%s (%f); counter reset during run?", outcome, v))
		}
	}

	promSuccess := s.Prometheus.CompletedByOutcome["success"]
	if s.Completion.Completed > 0 && promSuccess > 0 {
		diff := math.Abs(promSuccess-float64(s.Completion.Completed)) / float64(s.Completion.Completed)
		if diff > 0.05 {
			warnings = append(warnings, fmt.Sprintf(
				"Prometheus success delta %.0f differs from DB completed %d by %.1f%% (scrape boundary or counter reset)",
				promSuccess, s.Completion.Completed, diff*100,
			))
		}
	}

	if s.Submission.HTTPErrors > 0 || s.Submission.Errors > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"submission errors: http=%d transport=%d",
			s.Submission.HTTPErrors, s.Submission.Errors,
		))
	}

	return warnings
}

func writeOutputs(o options, s summary, records []taskRecord, startSnap, endSnap *metricsSnapshot) error {
	if err := writeJSON(filepath.Join(o.outDir, "summary.json"), s); err != nil {
		return err
	}

	if startSnap != nil {
		if err := writeJSON(filepath.Join(o.outDir, "prom_start.json"), startSnap); err != nil {
			return err
		}
	}
	if endSnap != nil {
		if err := writeJSON(filepath.Join(o.outDir, "prom_end.json"), endSnap); err != nil {
			return err
		}
	}

	f, err := os.Create(filepath.Join(o.outDir, "tasks.csv"))
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	defer w.Flush()

	header := []string{
		"task_id", "status", "attempt", "http_status", "submit_latency_ms",
		"created_at", "started_at", "finished_at",
		"queue_wait_ms", "executor_observed_ms", "end_to_end_ms",
		"submit_error",
	}
	if err := w.Write(header); err != nil {
		return err
	}

	for _, r := range records {
		created := ""
		if !r.CreatedAt.IsZero() {
			created = r.CreatedAt.Format(time.RFC3339Nano)
		}
		started := ""
		if !r.StartedAt.IsZero() {
			started = r.StartedAt.Format(time.RFC3339Nano)
		}
		finished := ""
		if !r.FinishedAt.IsZero() {
			finished = r.FinishedAt.Format(time.RFC3339Nano)
		}

		queue := ""
		if !r.CreatedAt.IsZero() && !r.StartedAt.IsZero() {
			queue = strconv.FormatFloat(ms(r.StartedAt.Sub(r.CreatedAt)), 'f', 3, 64)
		}
		exec := ""
		if !r.StartedAt.IsZero() && !r.FinishedAt.IsZero() {
			exec = strconv.FormatFloat(ms(r.FinishedAt.Sub(r.StartedAt)), 'f', 3, 64)
		}
		e2e := ""
		if !r.CreatedAt.IsZero() && !r.FinishedAt.IsZero() {
			e2e = strconv.FormatFloat(ms(r.FinishedAt.Sub(r.CreatedAt)), 'f', 3, 64)
		}

		row := []string{
			strconv.FormatInt(r.TaskID, 10),
			r.Status,
			strconv.Itoa(r.Attempt),
			strconv.Itoa(r.HTTPStatus),
			strconv.FormatFloat(ms(r.SubmitLatency), 'f', 3, 64),
			created, started, finished,
			queue, exec, e2e,
			r.SubmitError,
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}

	return w.Error()
}

func writeJSON(path string, v any) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
