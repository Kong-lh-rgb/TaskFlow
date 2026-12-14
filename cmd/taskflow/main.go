// Command taskflow 是 TaskFlow 的进程入口：
// 按 -role 装配依赖、启动对应组件并处理优雅退出。
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"taskflow/internal/auth"
	"taskflow/internal/config"
	"taskflow/internal/httpapi"
	"taskflow/internal/lifecycle"
	"taskflow/internal/metrics"
	"taskflow/internal/mq"
	"taskflow/internal/research"
	"taskflow/internal/store"
	"taskflow/internal/task"
)

// app 保存当前角色启动的组件及其生命周期句柄。
// 未启动的组件对应字段保持 nil / 零值。
type app struct {
	role       role
	instanceID string

	// HTTP（api / all）
	server *http.Server

	// Prometheus /metrics（所有角色）
	metrics       *metrics.Metrics
	metricsAddr   string
	metricsServer *http.Server

	// MySQL 轮询 Worker（worker / all）
	workerCtx     context.Context
	cancelWorkers context.CancelFunc
	stopWorkers   chan struct{}
	workerWG      sync.WaitGroup

	// RabbitMQ Consumer（worker / all）
	consumerCtx     context.Context
	cancelConsumers context.CancelFunc
	stopConsumers   chan struct{}
	consumerWG      sync.WaitGroup

	// Recovery（scheduler / all）
	recoveryCtx    context.Context
	cancelRecovery context.CancelFunc
	recoveryWG     sync.WaitGroup

	// Outbox Publisher（api / all）
	outboxCtx    context.Context
	cancelOutbox context.CancelFunc
	outboxWG     sync.WaitGroup

	// Redis sessions/rate limiting（api / all）
	redisClient *redis.Client
	redisCancel context.CancelFunc
	redisWG     sync.WaitGroup
}

func main() {
	roleFlag := flag.String(
		"role",
		string(roleAll),
		"process role: all|api|worker|scheduler",
	)
	flag.Parse()

	r, err := parseRole(*roleFlag)
	if err != nil {
		log.Fatal(err)
	}

	instanceID := resolveInstanceID()
	log.Printf(
		"TaskFlow starting: role=%s instance=%s",
		r, instanceID,
	)

	// 1. 加载配置并连接 MySQL
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	st, err := store.Open(cfg.DSN)
	if err != nil {
		log.Fatal("MySQL connection failed: ", err)
	}

	// MySQL 必须在所有使用它的 goroutine 退出后关闭。
	defer st.Close()

	log.Printf(
		"MySQL connected: role=%s instance=%s",
		r, instanceID,
	)

	// 2. 远程 deep-research：在 Worker 启动前建立 client，失败则启动失败。
	var remoteResearch task.ResearchExecutor
	if cfg.RemoteResearch &&
		(r.startsPollingWorkers() || r.startsConsumers()) {
		executor, err := research.NewRemoteExecutor(st, research.Config{
			NodeAddr:      cfg.ResearchNodeAddr,
			NodeID:        cfg.ResearchNodeID,
			ReportsDir:    cfg.RemoteReportsDir,
			RPCTimeout:    cfg.RemoteRPCTimeout,
			PollInterval:  cfg.RemotePollInterval,
			JobTimeout:    cfg.RemoteJobTimeout,
			CancelTimeout: cfg.RemoteCancelTimeout,
		})
		if err != nil {
			log.Fatal("remote research init failed: ", err)
		}
		defer executor.Close()
		remoteResearch = executor
	}

	// 3. V3 auth runtime (HTTP roles only). Redis is not authoritative for
	// tasks; an outage degrades sessions/limits, not execution.
	var authCfg httpapi.AuthConfig
	var redisClient *redis.Client
	if r.startsHTTP() {
		redisClient = auth.NewRedisClient(auth.RedisOptions{
			Addr:         cfg.RedisAddr,
			Password:     cfg.RedisPassword,
			DB:           cfg.RedisDB,
			PoolSize:     cfg.RedisPoolSize,
			DialTimeout:  cfg.RedisDialTimeout,
			ReadTimeout:  cfg.RedisReadTimeout,
			WriteTimeout: cfg.RedisWriteTimeout,
		})

		authCfg = httpapi.AuthConfig{
			Service:                        auth.NewService(st, auth.NewRedisSessions(redisClient, cfg.SessionTTL), cfg.SessionTTL),
			Limiter:                        auth.NewRedisLimiter(redisClient),
			CookieName:                     cfg.SessionCookieName,
			CookieSecure:                   cfg.CookieSecure,
			SessionTTL:                     cfg.SessionTTL,
			AllowedOrigins:                 cfg.AllowedOrigins,
			TaskRateLimitPerMinute:         cfg.TaskRateLimitPerMinute,
			DeepResearchRateLimitPerMinute: cfg.DeepResearchRateLimitPerMinute,
			AuthIPRateLimitPerMinute:       cfg.AuthIPRateLimitPerMinute,
			AuthEmailRateLimitPerMinute:    cfg.AuthEmailRateLimitPerMinute,
		}

		if err := auth.Ping(
			context.Background(), redisClient, 2*time.Second,
		); err != nil {
			log.Printf("Redis unavailable at startup: %v", err)
		} else {
			log.Printf(
				"Redis connected: role=%s instance=%s addr=%s",
				r, instanceID, cfg.RedisAddr,
			)
		}
	}

	// 4. 按角色装配并启动组件
	a := newApp(r, cfg, st, instanceID, remoteResearch, authCfg)
	a.redisClient = redisClient
	a.logReady()
	a.startMetrics()
	a.startRedisHealth()

	// 3. 捕获退出信号
	sigCtx, stopSignal := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer stopSignal()

	serverErr := a.startHTTP()

	select {
	case <-sigCtx.Done():
		log.Printf(
			"Shutdown signal received: role=%s instance=%s",
			r, instanceID,
		)
	case err := <-serverErr:
		log.Printf(
			"HTTP server failed: role=%s instance=%s error=%v",
			r, instanceID, err,
		)
	}

	// 恢复默认信号行为，第二次 Ctrl+C 可强制终止
	stopSignal()

	// 4. 按依赖倒序优雅退出
	a.shutdown()

	log.Printf(
		"TaskFlow stopped: role=%s instance=%s",
		r, instanceID,
	)
}

// newApp 按角色启动组件。每个角色只初始化自己需要的依赖：
// scheduler 不会创建 Service、不会接触 RabbitMQ 配置。
func newApp(
	r role,
	cfg config.Config,
	st *store.Store,
	instanceID string,
	remoteResearch task.ResearchExecutor,
	authCfg httpapi.AuthConfig,
) *app {
	m := metrics.New()

	a := &app{
		role:        r,
		instanceID:  instanceID,
		metrics:     m,
		metricsAddr: cfg.MetricsAddr,
	}

	// api / all：HTTP 接口
	if r.startsHTTP() {
		handler := httpapi.New(
			st,
			httpapi.WithMetrics(m),
			httpapi.WithReportsDir(cfg.ReportDir),
			httpapi.WithPrometheusURL(cfg.PrometheusURL),
			httpapi.WithAuth(authCfg),
		)

		a.server = &http.Server{
			Addr:              ":" + cfg.Port,
			Handler:           handler.Routes(),
			ReadHeaderTimeout: 5 * time.Second,
		}
	}

	// worker / all：轮询 Worker 与 Consumer 共享同一个 Service
	if r.startsPollingWorkers() || r.startsConsumers() {
		svc := task.NewServiceWithBusiness(st, st)
		svc.SetInstanceID(instanceID)
		svc.SetMetrics(m)

		if remoteResearch != nil {
			svc.SetRemoteResearchExecutor(remoteResearch)
		} else if cfg.ResearchPython != "" {
			svc.SetDeepResearch(task.DeepResearchConfig{
				PythonPath:  cfg.ResearchPython,
				RunnerPath:  cfg.ResearchRunner,
				WorkDir:     cfg.ResearchWorkdir,
				ReportsDir:  cfg.ResearchReportsDir,
				Timeout:     cfg.ResearchTimeout,
				GracePeriod: cfg.ResearchGrace,
			})
		}

		if r.startsPollingWorkers() {
			a.workerCtx, a.cancelWorkers = context.WithCancel(
				context.Background(),
			)

			// 关闭该 channel 表示停止领取新任务，
			// 不会立即取消已经在执行的任务。
			a.stopWorkers = make(chan struct{})

			lifecycle.StartWorkers(
				a.workerCtx,
				a.stopWorkers,
				svc,
				lifecycle.DefaultWorkerCount,
				lifecycle.PollConfig{
					IdleMin:  cfg.WorkerIdleMin,
					IdleMax:  cfg.WorkerIdleMax,
					ErrorMin: cfg.WorkerErrorMin,
					ErrorMax: cfg.WorkerErrorMax,
				},
				&a.workerWG,
			)
		}

		if r.startsConsumers() {
			a.consumerCtx, a.cancelConsumers = context.WithCancel(
				context.Background(),
			)
			a.stopConsumers = make(chan struct{})

			mq.StartConsumers(
				a.consumerCtx,
				a.stopConsumers,
				cfg.AMQPURL,
				svc,
				&a.consumerWG,
			)
		}
	}

	// scheduler / all：Recovery
	if r.startsRecovery() {
		a.recoveryCtx, a.cancelRecovery = context.WithCancel(
			context.Background(),
		)

		lifecycle.StartRecovery(
			a.recoveryCtx, st, m, &a.recoveryWG,
		)
	}

	// api / all：Outbox Publisher
	if r.startsOutbox() {
		a.outboxCtx, a.cancelOutbox = context.WithCancel(
			context.Background(),
		)

		lifecycle.StartOutboxPublisher(
			a.outboxCtx, st, cfg.AMQPURL, &a.outboxWG,
		)
	}

	return a
}

// logReady 打印当前角色实际启用的组件。
func (a *app) logReady() {
	log.Printf(
		"TaskFlow ready: role=%s instance=%s http=%t outbox=%t polling_workers=%t consumers=%t recovery=%t",
		a.role,
		a.instanceID,
		a.server != nil,
		a.cancelOutbox != nil,
		a.stopWorkers != nil,
		a.stopConsumers != nil,
		a.cancelRecovery != nil,
	)
}

// startHTTP 启动 HTTP 服务。
// 非 HTTP 角色不会创建 listener，返回 nil channel。
func (a *app) startHTTP() <-chan error {
	if a.server == nil {
		return nil
	}

	serverErr := make(chan error, 1)

	go func() {
		log.Printf(
			"HTTP server listening: role=%s instance=%s addr=%s",
			a.role, a.instanceID, a.server.Addr,
		)

		err := a.server.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	return serverErr
}

// startMetrics 启动独立的 Prometheus /metrics 服务。
// 端口冲突时只记录错误，不影响任务执行。
func (a *app) startMetrics() {
	if a.metrics == nil {
		return
	}

	a.metricsServer = &http.Server{
		Addr:              a.metricsAddr,
		Handler:           a.metrics.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf(
			"Metrics server listening: role=%s instance=%s addr=%s",
			a.role, a.instanceID, a.metricsAddr,
		)

		err := a.metricsServer.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf(
				"Metrics server failed: role=%s instance=%s error=%v",
				a.role, a.instanceID, err,
			)
		}
	}()
}

// startRedisHealth keeps taskflow_redis_up fresh and logs state changes.
func (a *app) startRedisHealth() {
	if a.redisClient == nil || a.metrics == nil {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	a.redisCancel = cancel
	a.redisWG.Add(1)

	go func() {
		defer a.redisWG.Done()

		lastUp := false
		checked := false
		check := func() {
			err := auth.Ping(ctx, a.redisClient, 2*time.Second)
			up := err == nil
			a.metrics.RedisUp(up)

			if up {
				if !checked || !lastUp {
					log.Printf(
						"Redis health check: up (role=%s instance=%s)",
						a.role, a.instanceID,
					)
				}
			} else {
				a.metrics.RedisError()
				if !checked || lastUp {
					log.Printf(
						"Redis health check: down (role=%s instance=%s): %v",
						a.role, a.instanceID, err,
					)
				}
			}
			lastUp = up
			checked = true
		}

		check()

		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				check()
			}
		}
	}()
}

// shutdown 按依赖倒序停止组件。
// 返回时所有使用数据库的 goroutine 都已退出，
// 调用方随后才执行 db.Close()。
func (a *app) shutdown() {
	// 1. 先停止 HTTP 服务
	if a.server != nil {
		shutdownCtx, cancelShutdown := context.WithTimeout(
			context.Background(), 5*time.Second,
		)

		if err := a.server.Shutdown(shutdownCtx); err != nil {
			log.Printf(
				"HTTP shutdown error: role=%s instance=%s error=%v",
				a.role, a.instanceID, err,
			)
			_ = a.server.Close()
		}
		cancelShutdown()

		log.Printf(
			"HTTP server stopped: role=%s instance=%s",
			a.role, a.instanceID,
		)
	}

	// 2. 停止接单并排空正在执行的任务
	a.drainIntake()

	// 3. 停止 Recovery
	if a.cancelRecovery != nil {
		a.cancelRecovery()
		a.recoveryWG.Wait()

		log.Printf(
			"Recovery stopped: role=%s instance=%s",
			a.role, a.instanceID,
		)
	}

	// 4. 停止 Outbox Publisher（在关闭数据库之前）
	if a.cancelOutbox != nil {
		a.cancelOutbox()
		a.outboxWG.Wait()

		log.Printf(
			"Outbox Publisher stopped: role=%s instance=%s",
			a.role, a.instanceID,
		)
	}

	// 5. 停止 Redis 健康检查并关闭连接池
	if a.redisCancel != nil {
		a.redisCancel()
		a.redisWG.Wait()
	}
	if a.redisClient != nil {
		if err := a.redisClient.Close(); err != nil {
			log.Printf("Redis close error: %v", err)
		}
		log.Printf(
			"Redis client stopped: role=%s instance=%s",
			a.role, a.instanceID,
		)
	}

	// 6. 最后停止 Metrics Server
	if a.metricsServer != nil {
		ctx, cancel := context.WithTimeout(
			context.Background(), 3*time.Second,
		)
		_ = a.metricsServer.Shutdown(ctx)
		cancel()

		log.Printf(
			"Metrics server stopped: role=%s instance=%s",
			a.role, a.instanceID,
		)
	}
}

// drainIntake 关闭停止信号，等待 Worker / Consumer 排空；
// 超时后取消正在执行的任务，保留现有退出时间限制。
func (a *app) drainIntake() {
	type drainGroup struct {
		name   string
		stop   chan struct{}
		cancel context.CancelFunc
		wg     *sync.WaitGroup
	}

	groups := make([]drainGroup, 0, 2)

	if a.stopWorkers != nil {
		groups = append(groups, drainGroup{
			name:   "workers",
			stop:   a.stopWorkers,
			cancel: a.cancelWorkers,
			wg:     &a.workerWG,
		})
	}

	if a.stopConsumers != nil {
		groups = append(groups, drainGroup{
			name:   "consumers",
			stop:   a.stopConsumers,
			cancel: a.cancelConsumers,
			wg:     &a.consumerWG,
		})
	}

	if len(groups) == 0 {
		return
	}

	for _, g := range groups {
		close(g.stop)
	}

	log.Printf(
		"Worker/Consumer draining started: role=%s instance=%s",
		a.role, a.instanceID,
	)

	drainDone := make(chan struct{})
	var drainWG sync.WaitGroup

	drainWG.Add(len(groups))

	for _, g := range groups {
		go func(g drainGroup) {
			g.wg.Wait()
			drainWG.Done()
		}(g)
	}

	go func() {
		drainWG.Wait()
		close(drainDone)
	}()

	// 最多等待 10 秒
	select {
	case <-drainDone:
		log.Println("All workers and consumers stopped gracefully")

	case <-time.After(10 * time.Second):
		log.Println("Drain timeout, cancelling tasks")

		for _, g := range groups {
			g.cancel()
		}

		// 允许执行中的任务响应取消信号
		select {
		case <-drainDone:
			log.Println("Workers and consumers cancelled")
		case <-time.After(2 * time.Second):
			log.Println("Cancellation timeout")
		}
	}
}
