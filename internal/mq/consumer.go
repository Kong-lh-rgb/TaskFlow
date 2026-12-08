package mq

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"taskflow/internal/task"
)

const (
	consumerCount    = 3
	consumerPrefetch = 1

	// 数据库/系统错误时，等待一小段时间再重新入队，
	// 避免 RabbitMQ 热循环。
	consumerRetryDelay = time.Second

	// 连接断开后的重连退避。
	reconnectInitialWait = time.Second
	reconnectMaxWait     = 30 * time.Second

	// 连接稳定运行超过该时间后，重置重连退避。
	reconnectStableAfter = 10 * time.Second
)

// StartConsumers 启动 RabbitMQ Consumer supervisor。
//
// ctx 取消会中断正在执行的任务；
// stop 关闭只停止接收新消息，等待已投递的消息处理完。
func StartConsumers(
	ctx context.Context,
	stop <-chan struct{},
	url string,
	svc *task.Service,
	wg *sync.WaitGroup,
) {
	wg.Add(1)

	go func() {
		defer wg.Done()

		wait := reconnectInitialWait

		for {
			if ctx.Err() != nil || stopped(stop) {
				log.Println("Consumer stopped")
				return
			}

			began := time.Now()
			runConsumerSession(ctx, stop, url, svc)

			if ctx.Err() != nil || stopped(stop) {
				log.Println("Consumer stopped")
				return
			}

			// 连接稳定运行过，重置退避
			if time.Since(began) >= reconnectStableAfter {
				wait = reconnectInitialWait
			}

			log.Printf("Consumer reconnecting in %s", wait)

			select {
			case <-ctx.Done():
				log.Println("Consumer stopped")
				return

			case <-stop:
				log.Println("Consumer stopped")
				return

			case <-time.After(wait):
			}

			wait *= 2
			if wait > reconnectMaxWait {
				wait = reconnectMaxWait
			}
		}
	}()
}

func stopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// runConsumerSession 建立一次 RabbitMQ 连接，
// 在连接上运行 consumerCount 个独立的 Consumer。
// 每个 Consumer 使用自己的 Channel 和 prefetch=1，
// 因此最多有 consumerCount 条消息并发执行。
func runConsumerSession(
	ctx context.Context,
	stop <-chan struct{},
	url string,
	svc *task.Service,
) {
	if url == "" {
		log.Println("Consumer: TASKFLOW_AMQP_URL is required")
		return
	}

	conn, err := Connect(url)
	if err != nil {
		log.Printf("Consumer connect RabbitMQ: %v", err)
		return
	}
	defer conn.Close()

	// 连接断开时通知 supervisor
	closeCh := conn.NotifyClose(make(chan *amqp.Error, 1))

	sessionCtx, cancelSession := context.WithCancel(ctx)
	defer cancelSession()

	errCh := make(chan error, consumerCount)

	var wg sync.WaitGroup

	for id := 1; id <= consumerCount; id++ {
		wg.Add(1)
		go consumeWorker(
			sessionCtx, stop, svc, id, conn, errCh, &wg,
		)
	}

	log.Printf(
		"Consumer connected: queue=%s consumers=%d prefetch=%d",
		TaskQueue, consumerCount, consumerPrefetch,
	)

	workersDone := make(chan struct{})

	go func() {
		wg.Wait()
		close(workersDone)
	}()

	graceful := false

	select {
	case <-stop:
		// 优雅退出：让 Consumer 取消订阅并处理已投递消息
		graceful = true
		log.Println("Consumer stop requested")

	case <-ctx.Done():
		log.Println("Consumer cancel requested")

	case amqpErr := <-closeCh:
		if amqpErr != nil {
			log.Printf("Consumer connection closed: %v", amqpErr)
		} else {
			log.Println("Consumer connection closed")
		}

	case err := <-errCh:
		log.Printf("Consumer worker error: %v", err)

	case <-workersDone:
	}

	if !graceful {
		cancelSession()
	}

	// 等待所有 Consumer 退出。
	// 硬取消时 ctx 已取消，未 ACK 的消息会在
	// Channel 关闭后由 RabbitMQ 重新投递。
	<-workersDone
}

// consumeWorker 使用独立的 Channel 订阅任务队列。
func consumeWorker(
	ctx context.Context,
	stop <-chan struct{},
	svc *task.Service,
	id int,
	conn *amqp.Connection,
	errCh chan<- error,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	ch, err := conn.Channel()
	if err != nil {
		errCh <- fmt.Errorf("consumer %d open channel: %w", id, err)
		return
	}
	defer ch.Close()

	if err := DeclareTaskQueue(ch); err != nil {
		errCh <- fmt.Errorf("consumer %d declare queue: %w", id, err)
		return
	}

	// 每个 Consumer 的预取上限为 1，
	// 防止消息堆积在单个 Consumer 中。
	if err := ch.Qos(consumerPrefetch, 0, false); err != nil {
		errCh <- fmt.Errorf("consumer %d set QoS: %w", id, err)
		return
	}

	tag := fmt.Sprintf(
		"taskflow-consumer-%d-%d",
		id, time.Now().UnixNano(),
	)

	deliveries, err := ch.Consume(
		TaskQueue,
		tag,
		false, // autoAck=false：手动 ACK
		false, // exclusive
		false, // noLocal
		false, // noWait
		nil,
	)
	if err != nil {
		errCh <- fmt.Errorf("consumer %d consume: %w", id, err)
		return
	}

	log.Printf(
		"Consumer %d started: queue=%s prefetch=%d",
		id, TaskQueue, consumerPrefetch,
	)

	for {
		select {
		case <-ctx.Done():
			// 硬取消：不再处理新消息。
			return

		case <-stop:
			// 优雅停止：先取消订阅，再处理已投递的消息。
			if err := ch.Cancel(tag, false); err != nil {
				log.Printf("Consumer %d cancel: %v", id, err)
			}

			for delivery := range deliveries {
				if ctx.Err() != nil {
					// 来不及处理的消息重新入队
					_ = delivery.Nack(false, true)
					continue
				}

				handleDelivery(ctx, svc, id, delivery)
			}

			return

		case delivery, ok := <-deliveries:
			if !ok {
				return
			}

			handleDelivery(ctx, svc, id, delivery)
		}
	}
}

// handleDelivery 处理一条任务通知，并根据结果 ACK/NACK。
func handleDelivery(
	ctx context.Context,
	svc *task.Service,
	id int,
	delivery amqp.Delivery,
) {
	var msg task.Message

	err := json.Unmarshal(delivery.Body, &msg)

	if err != nil || msg.TaskID <= 0 {
		log.Printf(
			"Consumer %d invalid message: task_id=%d error=%v",
			id, msg.TaskID, err,
		)

		// 格式非法：拒绝且不重新入队，避免无限循环
		if nackErr := delivery.Nack(false, false); nackErr != nil {
			log.Printf(
				"Consumer %d nack invalid message: %v",
				id, nackErr,
			)
		}
		return
	}

	outcome, err := svc.ProcessByID(ctx, id, msg.TaskID)

	if err != nil {
		if ctx.Err() != nil {
			// 进程正在退出，放弃本次执行，重新入队
			_ = delivery.Nack(false, true)
			return
		}

		log.Printf(
			"Consumer %d task=%d error: %v",
			id, msg.TaskID, err,
		)

		// 数据库临时不可用等系统错误：
		// 不 ACK，稍后重新投递，避免通知丢失。
		select {
		case <-ctx.Done():
			_ = delivery.Nack(false, true)
			return
		case <-time.After(consumerRetryDelay):
		}

		if nackErr := delivery.Nack(false, true); nackErr != nil {
			log.Printf(
				"Consumer %d nack task=%d: %v",
				id, msg.TaskID, nackErr,
			)
		}
		return
	}

	switch outcome {
	case task.OutcomeNotRunnable:
		// 重复投递、任务已完成/失败/正在执行，
		// MySQL 状态机已经负责该任务，ACK 即可。
		log.Printf(
			"Consumer %d task=%d not runnable, ack",
			id, msg.TaskID,
		)

	case task.OutcomeCompleted,
		task.OutcomeRetryScheduled,
		task.OutcomeFailed,
		task.OutcomeLeaseLost:
		// 数据库状态已提交，ACK 是安全的。

	default:
		log.Printf(
			"Consumer %d task=%d unexpected outcome=%d",
			id, msg.TaskID, outcome,
		)
	}

	// 只有数据库状态已经落库后才 ACK
	if err := delivery.Ack(false); err != nil {
		log.Printf(
			"Consumer %d ack task=%d: %v",
			id, msg.TaskID, err,
		)
	}
}
