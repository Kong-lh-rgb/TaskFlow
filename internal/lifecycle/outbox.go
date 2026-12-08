package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"taskflow/internal/mq"
	"taskflow/internal/store"
	"taskflow/internal/task"
)

const outboxBatchSize = 100

// StartOutboxPublisher 启动 Outbox Publisher。
func StartOutboxPublisher(
	ctx context.Context,
	st *store.Store,
	amqpURL string,
	wg *sync.WaitGroup,
) {
	wg.Add(1)

	go func() {
		defer wg.Done()

		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()

		log.Println("Outbox Publisher started")

		// 启动时立即尝试发布
		if err := PublishPendingEvents(ctx, st, amqpURL); err != nil &&
			ctx.Err() == nil {
			log.Printf("Outbox error: %v", err)
		}

		for {
			select {
			case <-ctx.Done():
				log.Println("Outbox Publisher stopped")
				return

			case <-ticker.C:
				if err := PublishPendingEvents(ctx, st, amqpURL); err != nil &&
					ctx.Err() == nil {
					log.Printf("Outbox error: %v", err)
				}
			}
		}
	}()
}

// PublishPendingEvents 查询未发布事件、逐条发送到 RabbitMQ，
// 并在 Publisher Confirm 后标记已发布。
func PublishPendingEvents(
	ctx context.Context,
	st *store.Store,
	amqpURL string,
) error {
	queryCtx, cancel := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancel()

	events, err := st.PendingEvents(queryCtx, outboxBatchSize)
	if err != nil {
		return err
	}

	// 没有待发布事件，不连接 RabbitMQ
	if len(events) == 0 {
		return nil
	}

	if amqpURL == "" {
		return fmt.Errorf("TASKFLOW_AMQP_URL is required")
	}

	conn, err := mq.Connect(amqpURL)
	if err != nil {
		return fmt.Errorf("connect RabbitMQ: %w", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	// 确保任务队列存在
	if err := mq.DeclareTaskQueue(ch); err != nil {
		return err
	}

	// 开启 Publisher Confirm 模式
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("enable publisher confirms: %w", err)
	}

	// 逐条发布、确认、更新数据库
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return err
		}

		body, err := json.Marshal(task.Message{
			TaskID: event.TaskID,
		})
		if err != nil {
			return err
		}

		confirmation, err := ch.PublishWithDeferredConfirmWithContext(
			ctx,
			"",           // 默认 Exchange
			mq.TaskQueue, // Routing Key
			false,
			false,
			amqp.Publishing{
				ContentType:  "application/json",
				DeliveryMode: amqp.Persistent,
				MessageId:    strconv.FormatInt(event.ID, 10),
				Body:         body,
			},
		)
		if err != nil {
			return fmt.Errorf(
				"publish event %d: %w",
				event.ID, err,
			)
		}

		if confirmation == nil {
			return fmt.Errorf("publisher confirms not enabled")
		}

		// 等待 RabbitMQ 确认
		confirmCtx, confirmCancel := context.WithTimeout(
			ctx, 5*time.Second,
		)

		acked, err := confirmation.WaitContext(confirmCtx)
		confirmCancel()

		if err != nil {
			return fmt.Errorf(
				"wait confirm event %d: %w",
				event.ID, err,
			)
		}

		if !acked {
			return fmt.Errorf(
				"RabbitMQ NACK event %d",
				event.ID,
			)
		}

		// Broker 确认后，标记 Outbox 已发布
		if err := st.MarkEventPublished(ctx, event.ID); err != nil {
			return fmt.Errorf(
				"mark event %d published: %w",
				event.ID, err,
			)
		}

		log.Printf(
			"Outbox published: event=%d task=%d",
			event.ID,
			event.TaskID,
		)
	}

	return nil
}
