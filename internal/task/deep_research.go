package task

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultDeepResearchTimeout = 10 * time.Minute
	defaultDeepResearchGrace   = 5 * time.Second
)

var deepResearchReportTypes = map[string]struct{}{
	"research_report": {},
	"detailed_report": {},
	"resource_report": {},
	"outline_report":  {},
	"subtopic_report": {},
}

// DeepResearchConfig 是 Go Worker 调用 Python Runner 的配置。
// 空路径表示未启用；main 只在四个路径都配置时注入该执行器。
type DeepResearchConfig struct {
	PythonPath  string
	RunnerPath  string
	WorkDir     string
	ReportsDir  string
	Timeout     time.Duration
	GracePeriod time.Duration
}

// SetDeepResearch 注入 deep-research 执行器。
// 必须在启动 Worker / Consumer 之前调用。
func (s *Service) SetDeepResearch(cfg DeepResearchConfig) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultDeepResearchTimeout
	}
	if cfg.GracePeriod <= 0 {
		cfg.GracePeriod = defaultDeepResearchGrace
	}
	s.deepResearch = &cfg
}

// DeepResearchRequest 是 deep-research 任务 description 的 JSON 结构。
type DeepResearchRequest struct {
	Query      string `json:"query"`
	ReportType string `json:"report_type"`
}

// deepResearchDescription 保留给包内旧测试/调用。
type deepResearchDescription = DeepResearchRequest

type deepResearchInput struct {
	TaskID     int64  `json:"task_id"`
	Attempt    int    `json:"attempt"`
	Query      string `json:"query"`
	ReportType string `json:"report_type"`
	ReportPath string `json:"report_path"`
}

type deepResearchEvent struct {
	Event       string `json:"event"`
	Status      string `json:"status"`
	Stage       string `json:"stage"`
	Message     string `json:"message"`
	ErrorType   string `json:"error_type"`
	TaskID      int64  `json:"task_id"`
	Attempt     int    `json:"attempt"`
	ReportPath  string `json:"report_path"`
	ReportType  string `json:"report_type"`
	Bytes       int64  `json:"bytes"`
	SHA256      string `json:"sha256"`
	SourceCount int64  `json:"source_count"`
}

type deepResearchResult struct {
	Status      string `json:"status"`
	ReportPath  string `json:"report_path"`
	ReportType  string `json:"report_type"`
	Bytes       int64  `json:"bytes"`
	SHA256      string `json:"sha256"`
	DurationMS  int64  `json:"duration_ms"`
	SourceCount int64  `json:"source_count,omitempty"`
}

func (s *Service) executeDeepResearch(
	ctx context.Context,
	t *Task,
) (string, error) {
	if s.deepResearch == nil {
		return "", errors.New("deep-research executor is not configured")
	}

	cfg := *s.deepResearch
	if err := validateDeepResearchConfig(cfg); err != nil {
		return "", err
	}

	request, err := parseDeepResearchDescription(t.Description)
	if err != nil {
		return "", err
	}

	reportsDir, err := filepath.Abs(cfg.ReportsDir)
	if err != nil {
		return "", fmt.Errorf("resolve reports dir: %w", err)
	}
	if err := os.MkdirAll(reportsDir, 0o755); err != nil {
		return "", fmt.Errorf("create reports dir: %w", err)
	}
	// Python 的 Path.resolve() 会解析 macOS /var -> /private/var 等符号链接。
	// 这里先解析目录，保证 Go 传给 Runner 的 report_path 与 Runner 回报的
	// final path 使用同一种形式。
	if resolved, err := filepath.EvalSymlinks(reportsDir); err == nil {
		reportsDir = resolved
	} else {
		return "", fmt.Errorf("resolve reports dir symlinks: %w", err)
	}

	reportPath := filepath.Join(
		reportsDir,
		fmt.Sprintf("task-%d-attempt-%d.md", t.ID, t.Attempt),
	)

	input, err := json.Marshal(deepResearchInput{
		TaskID:     t.ID,
		Attempt:    t.Attempt,
		Query:      request.Query,
		ReportType: request.ReportType,
		ReportPath: reportPath,
	})
	if err != nil {
		return "", fmt.Errorf("marshal deep-research input: %w", err)
	}

	execCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()

	started := time.Now()

	// 使用 CommandContext 负责超时/取消；Cancel 向整个进程组发 SIGTERM，
	// WaitDelay 提供宽限期。取消路径在 Wait 之后还会对进程组补 SIGKILL，
	// 防止 Python 派生的子进程变成孤儿。
	cmd := exec.CommandContext(
		execCtx, cfg.PythonPath, cfg.RunnerPath,
	)
	cmd.Dir = cfg.WorkDir
	cmd.Env = append(
		os.Environ(),
		"GPT_RESEARCHER_PATH="+cfg.WorkDir,
		"PYTHONUNBUFFERED=1",
	)
	cmd.Stdin = bytes.NewReader(input)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = cfg.GracePeriod
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", fmt.Errorf("deep-research stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return "", fmt.Errorf("deep-research stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start deep-research runner: %w", err)
	}

	pgid := cmd.Process.Pid

	var events []deepResearchEvent
	var scanErr error
	var stderrBuf tailBuffer
	stderrBuf.max = 32 * 1024

	var ioWG sync.WaitGroup

	ioWG.Add(1)
	go func() {
		defer ioWG.Done()

		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)

		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}

			var event deepResearchEvent
			if err := json.Unmarshal([]byte(line), &event); err != nil {
				log.Printf(
					"deep-research task=%d attempt=%d ignored non-JSON stdout line",
					t.ID, t.Attempt,
				)
				continue
			}

			events = append(events, event)

			if event.Event == "stage" || event.Event == "started" {
				log.Printf(
					"deep-research task=%d attempt=%d stage=%s status=%s",
					t.ID, t.Attempt, event.Stage, event.Status,
				)
			}
		}

		if err := scanner.Err(); err != nil {
			scanErr = err
		}
	}()

	ioWG.Add(1)
	go func() {
		defer ioWG.Done()
		_, _ = io.Copy(&stderrBuf, stderr)
	}()

	waitErr := cmd.Wait()
	ioWG.Wait()

	if execCtx.Err() != nil {
		// 宽限期已由 CommandContext/WaitDelay 处理；这里确保整个进程组
		// （包括 Python 启动的子进程）不再存活。
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		return "", fmt.Errorf(
			"deep-research task=%d attempt=%d timeout/cancel: %w",
			t.ID, t.Attempt, execCtx.Err(),
		)
	}

	var completed *deepResearchEvent
	var failed *deepResearchEvent

	for i := range events {
		switch events[i].Event {
		case "completed":
			completed = &events[i]
		case "error":
			failed = &events[i]
		}
	}

	if failed != nil {
		return "", fmt.Errorf(
			"deep-research task=%d attempt=%d runner error: %s: %s",
			t.ID, t.Attempt,
			failed.ErrorType, failed.Message,
		)
	}

	if waitErr != nil {
		return "", fmt.Errorf(
			"deep-research task=%d attempt=%d runner failed: %w; stderr=%s",
			t.ID, t.Attempt, waitErr, stderrBuf.String(),
		)
	}

	if scanErr != nil {
		return "", fmt.Errorf(
			"deep-research task=%d attempt=%d stdout scan: %w",
			t.ID, t.Attempt, scanErr,
		)
	}

	if completed == nil {
		return "", errors.New(
			"deep-research runner did not emit a completed event",
		)
	}

	if completed.Status != "completed" {
		return "", fmt.Errorf(
			"deep-research runner completed with status %q",
			completed.Status,
		)
	}

	if completed.TaskID != 0 && completed.TaskID != t.ID {
		return "", fmt.Errorf(
			"deep-research runner returned task_id=%d, want %d",
			completed.TaskID, t.ID,
		)
	}

	if completed.Attempt != 0 && completed.Attempt != t.Attempt {
		return "", fmt.Errorf(
			"deep-research runner returned attempt=%d, want %d",
			completed.Attempt, t.Attempt,
		)
	}

	if completed.ReportPath != "" {
		got, err := filepath.Abs(completed.ReportPath)
		if err != nil || filepath.Clean(got) != filepath.Clean(reportPath) {
			return "", fmt.Errorf(
				"deep-research runner reported unexpected report path %q",
				completed.ReportPath,
			)
		}
	}

	size, digest, err := inspectReport(reportPath)
	if err != nil {
		return "", err
	}

	result := deepResearchResult{
		Status:      "completed",
		ReportPath:  reportPath,
		ReportType:  request.ReportType,
		Bytes:       size,
		SHA256:      digest,
		DurationMS:  time.Since(started).Milliseconds(),
		SourceCount: completed.SourceCount,
	}

	raw, err := json.Marshal(result)
	if err != nil {
		return "", fmt.Errorf("marshal deep-research result: %w", err)
	}

	log.Printf(
		"deep-research task=%d attempt=%d completed report=%s bytes=%d duration=%s",
		t.ID, t.Attempt, reportPath, size, time.Since(started),
	)

	return string(raw), nil
}

func ParseDeepResearchRequest(
	description string,
) (DeepResearchRequest, error) {
	var request DeepResearchRequest

	if err := json.Unmarshal(
		[]byte(strings.TrimSpace(description)), &request,
	); err != nil {
		return DeepResearchRequest{}, fmt.Errorf(
			"deep-research description must be a JSON object with query and report_type: %w",
			err,
		)
	}

	request.Query = strings.TrimSpace(request.Query)
	if request.Query == "" {
		return DeepResearchRequest{}, errors.New(
			"deep-research query is required",
		)
	}
	if len(request.Query) > 8000 {
		return DeepResearchRequest{}, errors.New(
			"deep-research query is too long (max 8000 characters)",
		)
	}

	if request.ReportType == "" {
		request.ReportType = "research_report"
	}
	if _, ok := deepResearchReportTypes[request.ReportType]; !ok {
		return DeepResearchRequest{}, fmt.Errorf(
			"unsupported deep-research report_type %q",
			request.ReportType,
		)
	}

	return request, nil
}

func parseDeepResearchDescription(
	description string,
) (deepResearchDescription, error) {
	return ParseDeepResearchRequest(description)
}

func validateDeepResearchConfig(cfg DeepResearchConfig) error {
	switch {
	case cfg.PythonPath == "":
		return errors.New("deep-research python path is not configured")
	case cfg.RunnerPath == "":
		return errors.New("deep-research runner path is not configured")
	case cfg.WorkDir == "":
		return errors.New("deep-research work dir is not configured")
	case cfg.ReportsDir == "":
		return errors.New("deep-research reports dir is not configured")
	case cfg.Timeout <= 0:
		return errors.New("deep-research timeout must be positive")
	case cfg.GracePeriod <= 0:
		return errors.New("deep-research grace period must be positive")
	}

	return nil
}

func inspectReport(path string) (int64, string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return 0, "", fmt.Errorf(
			"deep-research report %s is missing: %w", path, err,
		)
	}
	if !info.Mode().IsRegular() {
		return 0, "", fmt.Errorf(
			"deep-research report %s is not a regular file", path,
		)
	}
	if info.Size() == 0 {
		return 0, "", fmt.Errorf(
			"deep-research report %s is empty", path,
		)
	}

	f, err := os.Open(path)
	if err != nil {
		return 0, "", fmt.Errorf("open report: %w", err)
	}
	defer f.Close()

	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return 0, "", fmt.Errorf("hash report: %w", err)
	}

	return info.Size(), hex.EncodeToString(hash.Sum(nil)), nil
}

// tailBuffer 只保留 stderr 的尾部，避免异常 Runner 无限输出占内存。
type tailBuffer struct {
	mu   sync.Mutex
	data []byte
	max  int
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.data = append(b.data, p...)
	if b.max > 0 && len(b.data) > b.max {
		b.data = append([]byte(nil), b.data[len(b.data)-b.max:]...)
	}

	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(string(b.data))
}
