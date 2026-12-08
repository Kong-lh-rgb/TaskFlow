// Package mq 是 RabbitMQ 基础设施层：
// 负责连接、队列声明、消息发布与消费。
package mq

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"

	"taskflow/internal/task"
)

// TaskQueue 是任务通知队列名称。
const TaskQueue = "taskflow.tasks"

// Connect 连接 RabbitMQ。
func Connect(url string) (*amqp.Connection, error) {
	return amqp.Dial(url)
}

// DeclareTaskQueue 声明持久化任务队列。
func DeclareTaskQueue(ch *amqp.Channel) error {
	_, err := ch.QueueDeclare(
		TaskQueue,
		true,  // durable：队列持久化
		false, // autoDelete
		false, // exclusive
		false, // noWait
		nil,
	)
	return err
}

// Publish 向任务队列发布一条任务通知。
func Publish(
	ctx context.Context,
	ch *amqp.Channel,
	taskID int64,
) error {
	body, err := json.Marshal(task.Message{
		TaskID: taskID,
	})
	if err != nil {
		return err
	}

	err = ch.PublishWithContext(
		ctx,
		"",        // 默认 Exchange
		TaskQueue, // Routing Key = 队列名
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
	if err != nil {
		return fmt.Errorf("publish task %d: %w", taskID, err)
	}

	return nil
}
