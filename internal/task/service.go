// Package task 是业务层：
// 负责任务认领后的执行、心跳续租、结果持久化与失败重试。
// 它只依赖 Repository 接口，不感知 MySQL / RabbitMQ 等基础设施。
package task

import (
	"context"
	"fmt"
	"log"
	"time"

	taskmetrics "taskflow/internal/metrics"
)

const (
	// LeaseSeconds 是任务执行租约长度。
	LeaseSeconds = 20

	// HeartbeatInterval 是心跳续租间隔。
	HeartbeatInterval = 5 * time.Second

	maxRetryDelay = 64
)

// Repository 是业务层依赖的任务存储接口，
// 由 internal/store 实现。
type Repository interface {
	// ClaimTask 在事务中认领任务。
	// taskID > 0 时只认领指定任务，否则认领下一个可执行任务。
	// owner 写入 lease_owner，仅用于观测；
	// 并发正确性由 status + attempt + lease 保证。
	// 返回 (nil, nil) 表示当前没有可认领的任务。
	ClaimTask(
		ctx context.Context,
		taskID int64,
		owner string,
	) (*Task, error)

	// RenewLease 续租。返回 false 表示租约已丢失。
	RenewLease(
		ctx context.Context,
		taskID int64,
		attempt int,
		owner string,
	) (bool, error)

	// MarkCompleted 持久化执行结果。
	// 返回 false 表示结果已过期（租约丢失或版本不匹配）。
	MarkCompleted(
		ctx context.Context,
		taskID int64,
		attempt int,
		result string,
	) (bool, error)

	// MarkFailedPermanently 标记永久失败。
	// 返回 false 表示结果已过期。
	MarkFailedPermanently(
		ctx context.Context,
		taskID int64,
		attempt int,
	) (bool, error)

	// ScheduleRetry 安排下一次执行。
	// 返回 false 表示结果已过期。
	ScheduleRetry(
		ctx context.Context,
		taskID int64,
		attempt int,
		delaySeconds int,
	) (bool, error)
}

// Service 实现任务的执行编排。
type Service struct {
	repo   Repository
	points PointExecutor

	// deepResearch 为 nil 表示未启用；只影响 deep-research 任务。
	deepResearch *DeepResearchConfig

	// remoteResearch 非 nil 时优先于本地 deep-research 执行器。
	remoteResearch ResearchExecutor

	// instanceID 标识当前进程实例，认领时写入 lease_owner。
	instanceID string

	// metrics 可为 nil；所有更新都是 nil-safe，不影响任务执行。
	metrics *taskmetrics.Metrics

	// postExecutionHook 仅用于可靠性测试注入故障，
	// 例如模拟 Worker 在业务提交后、任务完成落库前崩溃。
	// 生产环境必须保持 nil。
	postExecutionHook func(taskID int64)
}

// NewService 创建任务业务服务（不含 add-points 业务执行器）。
func NewService(repo Repository) *Service {
	return &Service{repo: repo}
}

// NewServiceWithBusiness 创建带业务执行器的任务服务。
// add-points 任务需要 points 非 nil。
func NewServiceWithBusiness(
	repo Repository,
	points PointExecutor,
) *Service {
	return &Service{repo: repo, points: points}
}

// SetInstanceID 设置实例标识，认领时写入 lease_owner。
// 必须在启动 Worker / Consumer 之前调用。
func (s *Service) SetInstanceID(id string) {
	s.instanceID = id
}

// SetMetrics 设置指标采集器。
// 必须在启动 Worker / Consumer 之前调用；nil 表示不采集。
func (s *Service) SetMetrics(m *taskmetrics.Metrics) {
	s.metrics = m
}

// workerOwner 生成 lease_owner：<instance>/w<workerID>。
func (s *Service) workerOwner(workerID int) string {
	instance := s.instanceID
	if instance == "" {
		instance = "worker"
	}

	return fmt.Sprintf("%s/w%d", instance, workerID)
}

// ResearchExecutor 是 deep-research 的执行抽象。
// 本地 Python Runner 与远程 gRPC Node 都实现该接口。
type ResearchExecutor interface {
	Execute(ctx context.Context, t *Task) (string, error)
}

// SetRemoteResearchExecutor 注入远程 deep-research 执行器。
// 非 nil 时优先于本地 Python Runner；必须在启动 Worker 前调用。
func (s *Service) SetRemoteResearchExecutor(executor ResearchExecutor) {
	s.remoteResearch = executor
}

// SetPostExecutionHook 设置“业务执行成功、任务完成落库之前”的钩子。
// 仅供故障注入测试使用，默认不启用；生产代码不要调用。
func (s *Service) SetPostExecutionHook(
	hook func(taskID int64),
) {
	s.postExecutionHook = hook
}

// ProcessNext 领取并执行下一个可执行任务（MySQL 轮询兜底）。
//
// claimed=false 表示当前没有可认领的任务；claimed=true 表示已认领到一个任务，
// 即使执行/落库返回错误。Worker 依赖该返回值决定“立即再领”还是“空闲退避”。
func (s *Service) ProcessNext(
	ctx context.Context,
	workerID int,
) (claimed bool, err error) {
	t, err := s.repo.ClaimTask(ctx, 0, s.workerOwner(workerID))
	if err != nil {
		return false, err
	}
	if t == nil {
		return false, nil
	}

	_, err = s.runClaimed(ctx, workerID, t)
	return true, err
}

// ProcessByID 按 RabbitMQ 消息中的 task_id 认领并执行指定任务。
// 任务当前不可执行时返回 OutcomeNotRunnable 而不是错误，
// 调用方可以安全 ACK（MySQL 中已有权威状态）。
func (s *Service) ProcessByID(
	ctx context.Context,
	workerID int,
	taskID int64,
) (Outcome, error) {
	t, err := s.repo.ClaimTask(
		ctx, taskID, s.workerOwner(workerID),
	)
	if err != nil {
		return OutcomeUnknown, err
	}
	if t == nil {
		return OutcomeNotRunnable, nil
	}

	return s.runClaimed(ctx, workerID, t)
}

// runClaimed 执行一个已经认领的任务：
// 复用 Executor、心跳、结果持久化与失败重试逻辑。
func (s *Service) runClaimed(
	ctx context.Context,
	workerID int,
	t *Task,
) (Outcome, error) {

	taskID := t.ID
	attempt := t.Attempt
	maxAttempts := t.MaxAttempts
	owner := s.workerOwner(workerID)
	taskType := taskmetrics.NormalizeTaskType(t.Name)

	log.Printf(
		"Worker %d claimed task=%d attempt=%d/%d",
		workerID, taskID, attempt, maxAttempts,
	)

	// 进程内正在执行的任务数；不等于 MySQL 全局 running 数。
	s.metrics.TaskStarted()
	defer s.metrics.TaskFinished()

	// ==============================
	// 1. 启动真正的业务 Executor
	// ==============================

	execCtx, cancelExec := context.WithCancel(ctx)
	defer cancelExec()

	type executionResult struct {
		value string
		err   error
	}

	resultCh := make(chan executionResult, 1)

	go func() {
		// 只统计 Executor 实际执行时间，不包含排队/认领等待。
		started := time.Now()
		value, err := s.executeClaimed(execCtx, t)
		s.metrics.ObserveTaskDuration(
			taskType, time.Since(started),
		)

		resultCh <- executionResult{
			value: value,
			err:   err,
		}
	}()

	// ==============================
	// 2. 心跳续租 + 等待执行结果
	// ==============================

	heartbeat := time.NewTicker(HeartbeatInterval)
	defer heartbeat.Stop()

	for {
		select {

		case <-ctx.Done():
			return OutcomeCancelled, ctx.Err()

		case <-heartbeat.C:
			ok, err := s.repo.RenewLease(
				ctx, taskID, attempt, owner,
			)
			if err != nil {
				return OutcomeUnknown, fmt.Errorf(
					"task %d heartbeat failed: %w",
					taskID, err,
				)
			}

			if !ok {
				log.Printf(
					"Worker %d lost lease: task=%d attempt=%d",
					workerID, taskID, attempt,
				)
				s.metrics.TaskCompleted(
					taskType, "lease_lost",
				)
				return OutcomeLeaseLost, nil
			}

			log.Printf(
				"Worker %d heartbeat: task=%d attempt=%d",
				workerID, taskID, attempt,
			)

		case execution := <-resultCh:
			if execution.err != nil {
				log.Printf(
					"Worker %d execution failed: task=%d error=%v",
					workerID, taskID, execution.err,
				)

				return s.markFailed(
					ctx, taskID, attempt, maxAttempts,
					workerID, taskType,
				)
			}

			// 业务已经执行并提交，但任务尚未标记完成。
			// 故障注入测试在此处模拟 Worker 崩溃。
			if s.postExecutionHook != nil {
				s.postExecutionHook(taskID)
			}

			return s.markCompleted(
				ctx, taskID, attempt, workerID,
				taskType, execution.value,
			)
		}
	}
}

// markCompleted 持久化成功结果。
func (s *Service) markCompleted(
	ctx context.Context,
	taskID int64,
	attempt int,
	workerID int,
	taskType string,
	value string,
) (Outcome, error) {

	ok, err := s.repo.MarkCompleted(ctx, taskID, attempt, value)
	if err != nil {
		return OutcomeUnknown, err
	}

	if !ok {
		// 迟到结果被 CAS 拒绝，不计入完成数，避免重复计数。
		log.Printf(
			"Worker %d stale completion: task=%d attempt=%d",
			workerID, taskID, attempt,
		)
		return OutcomeCompleted, nil
	}

	s.metrics.TaskCompleted(taskType, "success")

	log.Printf(
		"Worker %d completed task=%d result=%s",
		workerID, taskID, value,
	)

	return OutcomeCompleted, nil
}

// markFailed 根据剩余次数决定永久失败或指数退避重试。
func (s *Service) markFailed(
	ctx context.Context,
	taskID int64,
	attempt int,
	maxAttempts int,
	workerID int,
	taskType string,
) (Outcome, error) {

	// 达到最大次数：永久失败
	if attempt >= maxAttempts {
		ok, err := s.repo.MarkFailedPermanently(
			ctx, taskID, attempt,
		)
		if err != nil {
			return OutcomeUnknown, err
		}

		if !ok {
			log.Printf(
				"Worker %d stale failure: task=%d",
				workerID, taskID,
			)
			return OutcomeFailed, nil
		}

		s.metrics.TaskCompleted(
			taskType, "failed_permanently",
		)

		log.Printf(
			"Worker %d task=%d FAILED permanently",
			workerID, taskID,
		)

		return OutcomeFailed, nil
	}

	// 尚未达到最大次数：指数退避
	delay := retryDelay(attempt)

	ok, err := s.repo.ScheduleRetry(
		ctx, taskID, attempt, delay,
	)
	if err != nil {
		return OutcomeUnknown, err
	}

	if !ok {
		log.Printf(
			"Worker %d stale failure: task=%d",
			workerID, taskID,
		)
		return OutcomeRetryScheduled, nil
	}

	s.metrics.TaskCompleted(taskType, "retry_scheduled")
	s.metrics.TaskRetry(taskType)

	log.Printf(
		"Worker %d task=%d failed attempt=%d; retry in %ds",
		workerID, taskID, attempt, delay,
	)

	return OutcomeRetryScheduled, nil
}

// ==============================
// 指数退避
// ==============================

// 第一次失败等 2 秒
// 第二次失败等 4 秒
// 第三次失败等 8 秒
// 最多等待 64 秒
func retryDelay(attempt int) int {
	delay := 2

	for i := 1; i < attempt && delay < maxRetryDelay; i++ {
		delay *= 2
	}

	if delay > maxRetryDelay {
		return maxRetryDelay
	}

	return delay
}
