// Command taskflow 是 TaskFlow 的进程入口：
// 只负责装配依赖、启动后台循环、HTTP 服务与优雅退出。
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"taskflow/internal/config"
	"taskflow/internal/httpapi"
	"taskflow/internal/lifecycle"
	"taskflow/internal/mq"
	"taskflow/internal/store"
	"taskflow/internal/task"
)

func main() {
	// 1. 加载配置并连接 MySQL
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	st, err := store.Open(cfg.DSN)
	if err != nil {
		log.Fatal("MySQL connection failed: ", err)
	}
	defer st.Close()

	log.Println("MySQL connected")

	svc := task.NewServiceWithBusiness(st, st)

	// 2. Worker 生命周期
	workerCtx, cancelWorkers := context.WithCancel(
		context.Background(),
	)
	defer cancelWorkers()

	// 关闭该 channel 表示停止领取新任务，
	// 不会立即取消已经在执行的任务。
	stopWorkers := make(chan struct{})
	var workerWG sync.WaitGroup

	lifecycle.StartWorkers(
		workerCtx,
		stopWorkers,
		svc,
		lifecycle.DefaultWorkerCount,
		&workerWG,
	)

	// 3. Recovery 生命周期
	recoveryCtx, cancelRecovery := context.WithCancel(
		context.Background(),
	)
	var recoveryWG sync.WaitGroup

	lifecycle.StartRecovery(recoveryCtx, st, &recoveryWG)

	// 4. Outbox Publisher 生命周期
	outboxCtx, cancelOutbox := context.WithCancel(
		context.Background(),
	)
	var outboxWG sync.WaitGroup

	lifecycle.StartOutboxPublisher(
		outboxCtx, st, cfg.AMQPURL, &outboxWG,
	)

	// 5. RabbitMQ Consumer 生命周期
	consumerCtx, cancelConsumers := context.WithCancel(
		context.Background(),
	)
	stopConsumers := make(chan struct{})
	var consumerWG sync.WaitGroup

	mq.StartConsumers(
		consumerCtx,
		stopConsumers,
		cfg.AMQPURL,
		svc,
		&consumerWG,
	)

	// 6. HTTP 服务
	handler := httpapi.New(st)

	server := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           handler.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// 7. 捕获退出信号
	sigCtx, stopSignal := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer stopSignal()

	serverErr := make(chan error, 1)

	go func() {
		log.Printf("Server running on :%s", cfg.Port)

		err := server.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	select {
	case <-sigCtx.Done():
		log.Println("Shutdown signal received")
	case err := <-serverErr:
		log.Printf("HTTP server failed: %v", err)
	}

	// 恢复默认信号行为，第二次 Ctrl+C 可强制终止
	stopSignal()

	// 8. 先停止 HTTP 服务
	shutdownCtx, cancelShutdown := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP shutdown error: %v", err)
		_ = server.Close()
	}
	cancelShutdown()

	log.Println("HTTP server stopped")

	// 9. 停止领取新任务（Worker 和 Consumer），
	// 但允许正在执行的任务继续运行
	close(stopWorkers)
	close(stopConsumers)
	log.Println("Worker/Consumer draining started")

	drainDone := make(chan struct{})
	var drainWG sync.WaitGroup

	drainWG.Add(2)

	go func() {
		workerWG.Wait()
		drainWG.Done()
	}()

	go func() {
		consumerWG.Wait()
		drainWG.Done()
	}()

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
		cancelWorkers()
		cancelConsumers()

		// 允许执行中的任务响应取消信号
		select {
		case <-drainDone:
			log.Println("Workers and consumers cancelled")
		case <-time.After(2 * time.Second):
			log.Println("Cancellation timeout")
		}
	}

	// 10. 停止 Recovery
	cancelRecovery()
	recoveryWG.Wait()

	log.Println("Recovery stopped")

	// 11. 停止 Outbox Publisher（在关闭数据库之前）
	cancelOutbox()
	outboxWG.Wait()

	log.Println("Outbox Publisher stopped")
	log.Println("TaskFlow stopped")
}
