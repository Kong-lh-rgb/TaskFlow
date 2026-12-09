package research

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "taskflow/internal/research/pb"
	"taskflow/internal/store"
	"taskflow/internal/task"
)

type fakeBindingStore struct {
	mu      sync.Mutex
	byTask  map[int64]*store.RemoteExecution
	updates int
}

func newFakeBindingStore() *fakeBindingStore {
	return &fakeBindingStore{byTask: make(map[int64]*store.RemoteExecution)}
}

func (f *fakeBindingStore) EnsureRemoteExecution(
	_ context.Context,
	taskID int64,
	nodeID string,
	queryHash string,
	reportType string,
	executionID string,
) (*store.RemoteExecution, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if existing, ok := f.byTask[taskID]; ok {
		if existing.NodeID != nodeID ||
			existing.QueryHash != queryHash ||
			existing.ReportType != reportType {
			return nil, store.ErrRemoteExecutionConflict
		}
		return existing, nil
	}

	execution := &store.RemoteExecution{
		ExecutionID: executionID,
		TaskID:      taskID,
		NodeID:      nodeID,
		QueryHash:   queryHash,
		ReportType:  reportType,
		Status:      statusSubmitting,
	}
	f.byTask[taskID] = execution
	return execution, nil
}

func (f *fakeBindingStore) GetRemoteExecution(
	_ context.Context,
	taskID int64,
) (*store.RemoteExecution, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	execution, ok := f.byTask[taskID]
	if !ok {
		return nil, store.ErrNotFound
	}
	return execution, nil
}

func (f *fakeBindingStore) UpdateRemoteExecution(
	_ context.Context,
	executionID string,
	statusString string,
	reportPath string,
	reportSHA256 string,
	reportBytes int64,
	errMessage string,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates++
	for _, execution := range f.byTask {
		if execution.ExecutionID == executionID {
			execution.Status = statusString
			execution.ReportPath = reportPath
			execution.ReportSHA256 = reportSHA256
			execution.ReportBytes = reportBytes
			execution.Error = errMessage
			return nil
		}
	}
	return store.ErrNotFound
}

func (f *fakeBindingStore) seed(
	taskID int64,
	executionID string,
	statusString string,
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byTask[taskID] = &store.RemoteExecution{
		ExecutionID: executionID,
		TaskID:      taskID,
		NodeID:      "node-1",
		QueryHash:   queryHash("query", "research_report"),
		ReportType:  "research_report",
		Status:      statusString,
	}
}

type fakeNode struct {
	mu       sync.Mutex
	submits  int
	cancels  int
	getCalls int
	submitFn func(int, *pb.SubmitJobRequest) (*pb.SubmitJobResponse, error)
	getFn    func(int) (*pb.GetJobResponse, error)
	cancelFn func(int, *pb.CancelJobRequest) (*pb.CancelJobResponse, error)
}

func (f *fakeNode) SubmitJob(
	_ context.Context,
	req *pb.SubmitJobRequest,
	_ ...grpc.CallOption,
) (*pb.SubmitJobResponse, error) {
	f.mu.Lock()
	f.submits++
	call := f.submits
	fn := f.submitFn
	f.mu.Unlock()

	if fn != nil {
		return fn(call, req)
	}
	return &pb.SubmitJobResponse{
		ExecutionId: req.ExecutionId,
		Status:      pb.JobStatus_JOB_STATUS_QUEUED,
	}, nil
}

func (f *fakeNode) GetJob(
	_ context.Context,
	_ *pb.GetJobRequest,
	_ ...grpc.CallOption,
) (*pb.GetJobResponse, error) {
	f.mu.Lock()
	call := f.getCalls
	f.getCalls++
	fn := f.getFn
	f.mu.Unlock()

	if fn != nil {
		return fn(call)
	}
	return nil, status.Error(codes.NotFound, "not found")
}

func (f *fakeNode) CancelJob(
	_ context.Context,
	req *pb.CancelJobRequest,
	_ ...grpc.CallOption,
) (*pb.CancelJobResponse, error) {
	f.mu.Lock()
	f.cancels++
	call := f.cancels
	fn := f.cancelFn
	f.mu.Unlock()

	if fn != nil {
		return fn(call, req)
	}
	return &pb.CancelJobResponse{
		ExecutionId: req.ExecutionId,
		Status:      pb.JobStatus_JOB_STATUS_CANCELED,
	}, nil
}

func remoteTask(id int64, query string) *task.Task {
	description, _ := json.Marshal(task.DeepResearchRequest{
		Query:      query,
		ReportType: "research_report",
	})
	return &task.Task{
		ID:          id,
		Name:        "deep-research",
		Description: string(description),
		Attempt:     1,
	}
}

func writeReport(
	t *testing.T, dir, name, content string,
) (string, int64) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:]), int64(len(content))
}

func newTestExecutor(
	t *testing.T,
	bindings BindingStore,
	node NodeClient,
	reportsDir string,
) *Executor {
	t.Helper()
	executor, err := newWithDeps(bindings, node, Config{
		NodeAddr:      "node:50051",
		NodeID:        "node-1",
		ReportsDir:    reportsDir,
		RPCTimeout:    time.Second,
		PollInterval:  time.Millisecond,
		JobTimeout:    2 * time.Second,
		CancelTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return executor
}

func TestRemoteExecutorSubmitPollComplete(t *testing.T) {
	reportsDir := t.TempDir()
	sha, size := writeReport(
		t, reportsDir, "task-1-exec.md", "# remote report\n",
	)

	bindings := newFakeBindingStore()
	node := &fakeNode{}
	executionID := ""

	node.submitFn = func(
		_ int, req *pb.SubmitJobRequest,
	) (*pb.SubmitJobResponse, error) {
		executionID = req.ExecutionId
		return &pb.SubmitJobResponse{
			ExecutionId: executionID,
			Status:      pb.JobStatus_JOB_STATUS_QUEUED,
		}, nil
	}

	node.getFn = func(call int) (*pb.GetJobResponse, error) {
		if call == 0 {
			return nil, status.Error(codes.NotFound, "not found")
		}
		return &pb.GetJobResponse{
			ExecutionId:     executionID,
			TaskId:          1,
			Status:          pb.JobStatus_JOB_STATUS_COMPLETED,
			ReportPath:      "task-1-exec.md",
			ReportSha256:    sha,
			ReportBytes:     size,
			CreatedAtUnixMs: 1000,
			UpdatedAtUnixMs: 2000,
		}, nil
	}

	executor := newTestExecutor(t, bindings, node, reportsDir)
	value, err := executor.Execute(
		context.Background(), remoteTask(1, "query"),
	)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	var result remoteResult
	if err := json.Unmarshal([]byte(value), &result); err != nil {
		t.Fatal(err)
	}
	if result.ReportPath != "task-1-exec.md" ||
		result.Bytes != size ||
		result.SHA256 != sha ||
		result.ExecutionID != executionID {
		t.Fatalf("unexpected result: %+v", result)
	}
	if node.submits != 1 {
		t.Fatalf("submits=%d want 1", node.submits)
	}

	binding, _ := bindings.GetRemoteExecution(
		context.Background(), 1,
	)
	if binding.Status != statusCompleted ||
		binding.ReportPath != "task-1-exec.md" {
		t.Fatalf("binding: %+v", binding)
	}
}

func TestRemoteExecutorSubmitResponseLostThenResumes(t *testing.T) {
	reportsDir := t.TempDir()
	sha, size := writeReport(
		t, reportsDir, "task-2-exec.md", "# report\n",
	)

	bindings := newFakeBindingStore()
	node := &fakeNode{}
	executionID := ""

	node.submitFn = func(
		_ int, req *pb.SubmitJobRequest,
	) (*pb.SubmitJobResponse, error) {
		executionID = req.ExecutionId
		return nil, status.Error(codes.Unavailable, "response lost")
	}

	node.getFn = func(call int) (*pb.GetJobResponse, error) {
		switch call {
		case 0:
			return nil, status.Error(codes.NotFound, "not found")
		case 1:
			return &pb.GetJobResponse{
				ExecutionId: executionID,
				TaskId:      2,
				Status:      pb.JobStatus_JOB_STATUS_RUNNING,
			}, nil
		default:
			return &pb.GetJobResponse{
				ExecutionId:  executionID,
				TaskId:       2,
				Status:       pb.JobStatus_JOB_STATUS_COMPLETED,
				ReportPath:   "task-2-exec.md",
				ReportSha256: sha,
				ReportBytes:  size,
			}, nil
		}
	}

	executor := newTestExecutor(t, bindings, node, reportsDir)

	if _, err := executor.Execute(
		context.Background(), remoteTask(2, "query"),
	); err == nil {
		t.Fatal("first Execute should report uncertain submit")
	}

	value, err := executor.Execute(
		context.Background(), remoteTask(2, "query"),
	)
	if err != nil {
		t.Fatalf("second Execute: %v", err)
	}
	var result remoteResult
	if err := json.Unmarshal([]byte(value), &result); err != nil {
		t.Fatal(err)
	}
	if result.ExecutionID != executionID {
		t.Fatalf("execution id changed: %s vs %s", result.ExecutionID, executionID)
	}
	if node.submits != 1 {
		t.Fatalf("submits=%d want 1 (no duplicate remote job)", node.submits)
	}
}

func TestRemoteExecutorStateLossDoesNotResubmit(t *testing.T) {
	bindings := newFakeBindingStore()
	bindings.seed(3, "exec-lost", statusRunning)
	node := &fakeNode{}
	node.getFn = func(int) (*pb.GetJobResponse, error) {
		return nil, status.Error(codes.NotFound, "state lost")
	}

	executor := newTestExecutor(t, bindings, node, t.TempDir())
	_, err := executor.Execute(context.Background(), remoteTask(3, "query"))
	if !errors.Is(err, ErrRemoteStateLost) {
		t.Fatalf("error=%v want ErrRemoteStateLost", err)
	}
	if node.submits != 0 {
		t.Fatalf("submits=%d want 0", node.submits)
	}
}

func TestRemoteExecutorCapacity(t *testing.T) {
	bindings := newFakeBindingStore()
	node := &fakeNode{}
	node.getFn = func(int) (*pb.GetJobResponse, error) {
		return nil, status.Error(codes.NotFound, "not found")
	}
	node.submitFn = func(
		int, *pb.SubmitJobRequest,
	) (*pb.SubmitJobResponse, error) {
		return nil, status.Error(codes.ResourceExhausted, "full")
	}

	executor := newTestExecutor(t, bindings, node, t.TempDir())
	_, err := executor.Execute(context.Background(), remoteTask(4, "query"))
	if !errors.Is(err, ErrRemoteCapacity) {
		t.Fatalf("error=%v want ErrRemoteCapacity", err)
	}
}

func TestRemoteExecutorParentCancelDoesNotCancelRemote(t *testing.T) {
	bindings := newFakeBindingStore()
	bindings.seed(5, "exec-running", statusRunning)
	node := &fakeNode{}
	node.getFn = func(int) (*pb.GetJobResponse, error) {
		return &pb.GetJobResponse{
			ExecutionId: "exec-running",
			TaskId:      5,
			Status:      pb.JobStatus_JOB_STATUS_RUNNING,
		}, nil
	}

	executor := newTestExecutor(t, bindings, node, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	_, err := executor.Execute(ctx, remoteTask(5, "query"))
	if err == nil {
		t.Fatal("expected parent cancellation error")
	}
	if node.cancels != 0 {
		t.Fatalf("cancels=%d want 0; remote must survive worker loss", node.cancels)
	}
}

func TestRemoteExecutorJobTimeoutCallsCancel(t *testing.T) {
	bindings := newFakeBindingStore()
	bindings.seed(6, "exec-timeout", statusRunning)
	node := &fakeNode{}
	node.getFn = func(int) (*pb.GetJobResponse, error) {
		return &pb.GetJobResponse{
			ExecutionId: "exec-timeout",
			TaskId:      6,
			Status:      pb.JobStatus_JOB_STATUS_RUNNING,
		}, nil
	}

	executor := newTestExecutor(t, bindings, node, t.TempDir())
	executor.cfg.JobTimeout = 100 * time.Millisecond
	executor.cfg.PollInterval = 5 * time.Millisecond

	_, err := executor.Execute(context.Background(), remoteTask(6, "query"))
	if err == nil {
		t.Fatal("expected timeout")
	}
	if node.cancels != 1 {
		t.Fatalf("cancels=%d want 1", node.cancels)
	}
	binding, _ := bindings.GetRemoteExecution(
		context.Background(), 6,
	)
	if binding.Status != statusCanceled {
		t.Fatalf("binding status=%s", binding.Status)
	}
}

func TestRemoteExecutorReportHashMismatch(t *testing.T) {
	reportsDir := t.TempDir()
	_, size := writeReport(t, reportsDir, "bad.md", "# report\n")
	bindings := newFakeBindingStore()
	node := &fakeNode{}
	node.getFn = func(int) (*pb.GetJobResponse, error) {
		return &pb.GetJobResponse{
			ExecutionId:  "exec-bad",
			TaskId:       7,
			Status:       pb.JobStatus_JOB_STATUS_COMPLETED,
			ReportPath:   "bad.md",
			ReportSha256: "deadbeef",
			ReportBytes:  size,
		}, nil
	}
	bindings.seed(7, "exec-bad", statusRunning)

	executor := newTestExecutor(t, bindings, node, reportsDir)
	_, err := executor.Execute(context.Background(), remoteTask(7, "query"))
	if err == nil {
		t.Fatal("expected hash mismatch")
	}
	binding, _ := bindings.GetRemoteExecution(
		context.Background(), 7,
	)
	if binding.Status != statusFailed {
		t.Fatalf("binding status=%s", binding.Status)
	}
}

func TestRemoteExecutorNodeFailed(t *testing.T) {
	bindings := newFakeBindingStore()
	bindings.seed(8, "exec-failed", statusRunning)
	node := &fakeNode{}
	node.getFn = func(int) (*pb.GetJobResponse, error) {
		return &pb.GetJobResponse{
			ExecutionId: "exec-failed",
			TaskId:      8,
			Status:      pb.JobStatus_JOB_STATUS_FAILED,
			Error:       "agent failed",
		}, nil
	}

	executor := newTestExecutor(t, bindings, node, t.TempDir())
	_, err := executor.Execute(context.Background(), remoteTask(8, "query"))
	if err == nil || !strings.Contains(err.Error(), "agent failed") {
		t.Fatalf("unexpected error: %v", err)
	}
}
