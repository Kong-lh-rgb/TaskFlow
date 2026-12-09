// Package research implements the Go side of the remote deep-research
// execution protocol.
package research

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "taskflow/internal/research/pb"
	"taskflow/internal/store"
	"taskflow/internal/task"
)

const (
	statusSubmitting = "submitting"
	statusQueued     = "queued"
	statusRunning    = "running"
	statusCompleted  = "completed"
	statusFailed     = "failed"
	statusCanceled   = "canceled"
)

// ErrRemoteCapacity 表示 Python Node 当前容量不足；没有创建远端执行。
var ErrRemoteCapacity = errors.New("research node capacity exhausted")

// ErrRemoteStateLost 表示 MySQL 绑定存在，但 Node 查不到该 execution_id。
// 此时不能重新提交，否则可能启动第二个 GPT Researcher。
var ErrRemoteStateLost = errors.New("remote execution state lost")

// Config 是 Go RemoteExecutor 的连接与等待配置。
type Config struct {
	NodeAddr      string
	NodeID        string
	ReportsDir    string
	RPCTimeout    time.Duration
	PollInterval  time.Duration
	JobTimeout    time.Duration
	CancelTimeout time.Duration
}

func (c *Config) withDefaults() error {
	switch {
	case c.NodeAddr == "":
		return errors.New("research node address is required")
	case c.NodeID == "":
		return errors.New("research node id is required")
	case c.ReportsDir == "":
		return errors.New("shared reports dir is required")
	}

	if c.RPCTimeout <= 0 {
		c.RPCTimeout = 10 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 2 * time.Second
	}
	if c.JobTimeout <= 0 {
		c.JobTimeout = 10 * time.Minute
	}
	if c.CancelTimeout <= 0 {
		c.CancelTimeout = 5 * time.Second
	}

	reports, err := filepath.Abs(c.ReportsDir)
	if err != nil {
		return fmt.Errorf("resolve reports dir: %w", err)
	}
	c.ReportsDir = reports

	return nil
}

// BindingStore is the subset of store.Store used for remote bindings.
type BindingStore interface {
	EnsureRemoteExecution(
		ctx context.Context,
		taskID int64,
		nodeID string,
		queryHash string,
		reportType string,
		executionID string,
	) (*store.RemoteExecution, error)
	GetRemoteExecution(
		ctx context.Context,
		taskID int64,
	) (*store.RemoteExecution, error)
	UpdateRemoteExecution(
		ctx context.Context,
		executionID string,
		status string,
		reportPath string,
		reportSHA256 string,
		reportBytes int64,
		errMessage string,
	) error
}

// NodeClient is the generated gRPC client interface, with a small seam for
// deterministic tests.
type NodeClient interface {
	SubmitJob(
		ctx context.Context,
		in *pb.SubmitJobRequest,
		opts ...grpc.CallOption,
	) (*pb.SubmitJobResponse, error)
	GetJob(
		ctx context.Context,
		in *pb.GetJobRequest,
		opts ...grpc.CallOption,
	) (*pb.GetJobResponse, error)
	CancelJob(
		ctx context.Context,
		in *pb.CancelJobRequest,
		opts ...grpc.CallOption,
	) (*pb.CancelJobResponse, error)
}

// Executor implements task.ResearchExecutor against a remote Python node.
type Executor struct {
	store  BindingStore
	client NodeClient
	conn   *grpc.ClientConn
	cfg    Config
}

// NewRemoteExecutor dials the configured node. The connection is lazy.
func NewRemoteExecutor(
	st *store.Store,
	cfg Config,
) (*Executor, error) {
	if err := cfg.withDefaults(); err != nil {
		return nil, err
	}

	conn, err := grpc.NewClient(
		cfg.NodeAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("dial research node: %w", err)
	}

	return &Executor{
		store:  st,
		client: pb.NewResearchNodeClient(conn),
		conn:   conn,
		cfg:    cfg,
	}, nil
}

// newWithDeps is used by tests.
func newWithDeps(
	st BindingStore,
	client NodeClient,
	cfg Config,
) (*Executor, error) {
	if err := cfg.withDefaults(); err != nil {
		return nil, err
	}
	return &Executor{store: st, client: client, cfg: cfg}, nil
}

func (e *Executor) Close() error {
	if e.conn != nil {
		return e.conn.Close()
	}
	return nil
}

type remoteResult struct {
	Status      string `json:"status"`
	ExecutionID string `json:"execution_id"`
	NodeID      string `json:"node_id"`
	ReportPath  string `json:"report_path"`
	ReportType  string `json:"report_type"`
	Bytes       int64  `json:"bytes"`
	SHA256      string `json:"sha256"`
	DurationMS  int64  `json:"duration_ms"`
}

// Execute 是 task.ResearchExecutor 的远程实现。
func (e *Executor) Execute(
	ctx context.Context,
	t *task.Task,
) (string, error) {
	request, err := task.ParseDeepResearchRequest(t.Description)
	if err != nil {
		return "", err
	}

	executionID, err := newExecutionID()
	if err != nil {
		return "", err
	}

	binding, err := e.store.EnsureRemoteExecution(
		ctx,
		t.ID,
		e.cfg.NodeID,
		queryHash(request.Query, request.ReportType),
		request.ReportType,
		executionID,
	)
	if err != nil {
		return "", err
	}

	jobCtx, cancel := context.WithTimeout(ctx, e.cfg.JobTimeout)
	defer cancel()

	// 先查询同一个 execution_id，再决定是否提交。
	job, err := e.getJob(jobCtx, binding.ExecutionID)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			if binding.Status != statusSubmitting {
				return "", fmt.Errorf(
					"%w: execution=%s binding_status=%s",
					ErrRemoteStateLost,
					binding.ExecutionID, binding.Status,
				)
			}

			if err := e.submit(jobCtx, binding, request); err != nil {
				return "", err
			}
		} else {
			return "", err
		}
	} else {
		e.updateBindingFromJob(binding, job)
	}

	return e.waitForJob(jobCtx, ctx, binding, request)
}

func (e *Executor) submit(
	ctx context.Context,
	binding *store.RemoteExecution,
	request task.DeepResearchRequest,
) error {
	rpcCtx, cancel := context.WithTimeout(ctx, e.cfg.RPCTimeout)
	defer cancel()

	resp, err := e.client.SubmitJob(rpcCtx, &pb.SubmitJobRequest{
		ExecutionId: binding.ExecutionID,
		TaskId:      binding.TaskID,
		Query:       request.Query,
		ReportType:  request.ReportType,
	})
	if err != nil {
		switch status.Code(err) {
		case codes.ResourceExhausted:
			return fmt.Errorf("%w: %v", ErrRemoteCapacity, err)
		case codes.AlreadyExists:
			return fmt.Errorf(
				"research node conflict for execution=%s: %w",
				binding.ExecutionID, err,
			)
		case codes.Unavailable, codes.DeadlineExceeded:
			// 结果不确定：保持 submitting，下一次 attempt 先 GetJob。
			return fmt.Errorf(
				"submit remote job uncertain (execution=%s): %w",
				binding.ExecutionID, err,
			)
		default:
			return fmt.Errorf(
				"submit remote job: %w", err,
			)
		}
	}

	if resp.ExecutionId != "" && resp.ExecutionId != binding.ExecutionID {
		return fmt.Errorf(
			"node returned execution_id=%s, want %s",
			resp.ExecutionId, binding.ExecutionID,
		)
	}

	statusString := jobStatusString(resp.Status)
	e.setBinding(
		binding, statusString, "",
		"", 0, "",
	)

	return nil
}

func (e *Executor) getJob(
	ctx context.Context,
	executionID string,
) (*pb.GetJobResponse, error) {
	rpcCtx, cancel := context.WithTimeout(ctx, e.cfg.RPCTimeout)
	defer cancel()

	return e.client.GetJob(rpcCtx, &pb.GetJobRequest{
		ExecutionId: executionID,
	})
}

func (e *Executor) waitForJob(
	jobCtx context.Context,
	parentCtx context.Context,
	binding *store.RemoteExecution,
	request task.DeepResearchRequest,
) (string, error) {
	for {
		job, err := e.getJob(jobCtx, binding.ExecutionID)
		if err == nil {
			e.updateBindingFromJob(binding, job)

			switch job.Status {
			case pb.JobStatus_JOB_STATUS_COMPLETED:
				return e.validateAndResult(binding, request, job)

			case pb.JobStatus_JOB_STATUS_FAILED,
				pb.JobStatus_JOB_STATUS_CANCELED:
				return "", fmt.Errorf(
					"remote execution %s finished with status=%s: %s",
					binding.ExecutionID,
					jobStatusString(job.Status),
					job.Error,
				)

			case pb.JobStatus_JOB_STATUS_QUEUED,
				pb.JobStatus_JOB_STATUS_RUNNING:
				// 继续等待。

			default:
				return "", fmt.Errorf(
					"remote execution %s has unknown status %s",
					binding.ExecutionID,
					jobStatusString(job.Status),
				)
			}
		} else {
			switch status.Code(err) {
			case codes.NotFound:
				return "", fmt.Errorf(
					"%w: execution=%s disappeared after submission",
					ErrRemoteStateLost, binding.ExecutionID,
				)
			case codes.Unavailable, codes.DeadlineExceeded:
				// Node 暂时不可达；任务可能仍在运行，继续在 job timeout
				// 内查询同一个 execution_id，绝不提交新任务。
				log.Printf(
					"remote research node unavailable (execution=%s): %v",
					binding.ExecutionID, err,
				)
			default:
				return "", err
			}
		}

		timer := time.NewTimer(e.cfg.PollInterval)
		select {
		case <-jobCtx.Done():
			timer.Stop()

			if parentCtx.Err() != nil {
				// Go Worker 正在退出/失去租约。不要取消远端任务：
				// 远端执行与 Worker Lease 解耦，另一个 Worker 会接管。
				return "", fmt.Errorf(
					"remote execution %s left running for takeover: %w",
					binding.ExecutionID, parentCtx.Err(),
				)
			}

			// 本执行器自己的 timeout：显式取消远端任务。
			e.cancelRemote(binding.ExecutionID, "go remote job timeout")
			e.setBinding(
				binding, statusCanceled, "",
				"", 0, "go remote job timeout",
			)

			return "", fmt.Errorf(
				"remote execution %s timed out after %s",
				binding.ExecutionID, e.cfg.JobTimeout,
			)

		case <-timer.C:
			// continue polling
		}
	}
}

func (e *Executor) validateAndResult(
	binding *store.RemoteExecution,
	request task.DeepResearchRequest,
	job *pb.GetJobResponse,
) (string, error) {
	if job.ExecutionId != "" && job.ExecutionId != binding.ExecutionID {
		return "", fmt.Errorf(
			"node returned execution_id=%s, want %s",
			job.ExecutionId, binding.ExecutionID,
		)
	}
	if job.TaskId != 0 && job.TaskId != binding.TaskID {
		return "", fmt.Errorf(
			"node returned task_id=%d, want %d",
			job.TaskId, binding.TaskID,
		)
	}

	relative, path, err := e.resolveReportPath(job.ReportPath)
	if err != nil {
		e.setBinding(
			binding, statusFailed, job.ReportPath,
			job.ReportSha256, job.ReportBytes, err.Error(),
		)
		return "", err
	}

	size, digest, err := inspectReport(path)
	if err != nil {
		e.setBinding(
			binding, statusFailed, relative,
			job.ReportSha256, job.ReportBytes, err.Error(),
		)
		return "", err
	}

	if job.ReportBytes > 0 && size != job.ReportBytes {
		err := fmt.Errorf(
			"remote report size mismatch: got %d want %d",
			size, job.ReportBytes,
		)
		e.setBinding(
			binding, statusFailed, relative,
			job.ReportSha256, job.ReportBytes, err.Error(),
		)
		return "", err
	}

	if job.ReportSha256 == "" ||
		!strings.EqualFold(digest, job.ReportSha256) {
		err := fmt.Errorf(
			"remote report sha256 mismatch: got %s want %s",
			digest, job.ReportSha256,
		)
		e.setBinding(
			binding, statusFailed, relative,
			job.ReportSha256, job.ReportBytes, err.Error(),
		)
		return "", err
	}

	e.setBinding(
		binding, statusCompleted, relative,
		digest, size, "",
	)

	durationMS := job.UpdatedAtUnixMs - job.CreatedAtUnixMs
	if durationMS < 0 {
		durationMS = 0
	}

	result := remoteResult{
		Status:      statusCompleted,
		ExecutionID: binding.ExecutionID,
		NodeID:      binding.NodeID,
		ReportPath:  relative,
		ReportType:  request.ReportType,
		Bytes:       size,
		SHA256:      digest,
		DurationMS:  durationMS,
	}

	raw, err := json.Marshal(result)
	if err != nil {
		return "", err
	}

	log.Printf(
		"remote deep-research task=%d completed execution=%s report=%s bytes=%d",
		binding.TaskID, binding.ExecutionID, relative, size,
	)

	return string(raw), nil
}

func (e *Executor) resolveReportPath(
	relative string,
) (string, string, error) {
	clean := filepath.Clean(relative)
	if clean == "." ||
		filepath.IsAbs(clean) ||
		clean == ".." ||
		strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", "", fmt.Errorf(
			"invalid remote report path %q", relative,
		)
	}

	path := filepath.Join(e.cfg.ReportsDir, clean)
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", "", err
	}
	root := e.cfg.ReportsDir
	if abs != root &&
		!strings.HasPrefix(abs, root+string(filepath.Separator)) {
		return "", "", fmt.Errorf(
			"remote report path escapes reports dir: %q", relative,
		)
	}

	return clean, abs, nil
}

func (e *Executor) updateBindingFromJob(
	binding *store.RemoteExecution,
	job *pb.GetJobResponse,
) {
	statusString := jobStatusString(job.Status)
	if statusString == "" {
		return
	}

	if binding.Status == statusString &&
		binding.ReportPath == job.ReportPath &&
		binding.ReportSHA256 == job.ReportSha256 &&
		binding.ReportBytes == job.ReportBytes &&
		binding.Error == job.Error {
		return
	}

	e.setBinding(
		binding, statusString, job.ReportPath,
		job.ReportSha256, job.ReportBytes, job.Error,
	)
}

func (e *Executor) setBinding(
	binding *store.RemoteExecution,
	statusString string,
	reportPath string,
	reportSHA256 string,
	reportBytes int64,
	errMessage string,
) {
	binding.Status = statusString
	binding.ReportPath = reportPath
	binding.ReportSHA256 = reportSHA256
	binding.ReportBytes = reportBytes
	binding.Error = errMessage

	ctx, cancel := context.WithTimeout(
		context.Background(), 3*time.Second,
	)
	defer cancel()

	if err := e.store.UpdateRemoteExecution(
		ctx, binding.ExecutionID, statusString,
		reportPath, reportSHA256, reportBytes, errMessage,
	); err != nil {
		log.Printf(
			"update remote binding execution=%s status=%s: %v",
			binding.ExecutionID, statusString, err,
		)
	}
}

func (e *Executor) cancelRemote(executionID, reason string) {
	ctx, cancel := context.WithTimeout(
		context.Background(), e.cfg.CancelTimeout,
	)
	defer cancel()

	_, err := e.client.CancelJob(ctx, &pb.CancelJobRequest{
		ExecutionId: executionID,
		Reason:      reason,
	})
	if err != nil {
		log.Printf(
			"cancel remote execution %s: %v",
			executionID, err,
		)
	}
}

func jobStatusString(s pb.JobStatus) string {
	switch s {
	case pb.JobStatus_JOB_STATUS_QUEUED:
		return statusQueued
	case pb.JobStatus_JOB_STATUS_RUNNING:
		return statusRunning
	case pb.JobStatus_JOB_STATUS_COMPLETED:
		return statusCompleted
	case pb.JobStatus_JOB_STATUS_FAILED:
		return statusFailed
	case pb.JobStatus_JOB_STATUS_CANCELED:
		return statusCanceled
	default:
		return "unknown"
	}
}

func newExecutionID() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate execution id: %w", err)
	}
	return "dr-" + hex.EncodeToString(buf), nil
}

func queryHash(query, reportType string) string {
	sum := sha256.Sum256([]byte(query + "\x00" + reportType))
	return hex.EncodeToString(sum[:])
}

func inspectReport(path string) (int64, string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return 0, "", fmt.Errorf("remote report missing: %w", err)
	}
	if !info.Mode().IsRegular() {
		return 0, "", errors.New("remote report is not a regular file")
	}
	if info.Size() == 0 {
		return 0, "", errors.New("remote report is empty")
	}

	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()

	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return 0, "", err
	}

	return info.Size(), hex.EncodeToString(hash.Sum(nil)), nil
}
