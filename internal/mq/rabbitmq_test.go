package mq_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/joho/godotenv"
	amqp "github.com/rabbitmq/amqp091-go"

	"taskflow/internal/mq"
	"taskflow/internal/task"
)

func TestRabbitMQ(t *testing.T) {
	// go test 的工作目录是包目录，仓库根目录在两级之上。
	for _, path := range []string{".env", "../../.env"} {
		if err := godotenv.Load(path); err == nil {
			break
		}
	}

	url := os.Getenv("TASKFLOW_AMQP_URL")
	if url == "" {
		url = "amqp://taskflow:taskflow123@127.0.0.1:5672/"
	}

	// 1. 连接 RabbitMQ
	conn, err := mq.Connect(url)
	if err != nil {
		t.Fatal("RabbitMQ connection failed:", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()

	// 2. 创建独立的临时测试队列
	queue, err := ch.QueueDeclare(
		"",
		false,
		true,
		true,
		false,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	// 3. 订阅队列，使用手动 ACK
	deliveries, err := ch.Consume(
		queue.Name,
		"",
		false, // autoAck=false
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	// 4. 发布任务消息
	body, err := json.Marshal(task.Message{TaskID: 100})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancel()

	err = ch.PublishWithContext(
		ctx,
		"",
		queue.Name,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/json",
			Body:        body,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Log("Published task_id=100")

	// 5. 接收消息
	select {
	case msg, ok := <-deliveries:
		if !ok {
			t.Fatal("consumer closed")
		}

		var received task.Message
		if err := json.Unmarshal(msg.Body, &received); err != nil {
			t.Fatal(err)
		}

		if received.TaskID != 100 {
			t.Fatalf("unexpected task ID: %d", received.TaskID)
		}

		t.Logf("Received task_id=%d", received.TaskID)

		// 6. 处理成功后 ACK
		if err := msg.Ack(false); err != nil {
			t.Fatal(err)
		}

		t.Log("ACK sent")

	case <-ctx.Done():
		t.Fatal("message receive timeout")
	}
}
