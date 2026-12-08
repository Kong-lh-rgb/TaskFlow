package main

import (
	"fmt"
	"os"
)

// role 是进程角色，决定当前进程启动哪些组件。
type role string

const (
	roleAll       role = "all"
	roleAPI       role = "api"
	roleWorker    role = "worker"
	roleScheduler role = "scheduler"
)

// parseRole 校验 -role 参数。
func parseRole(s string) (role, error) {
	switch r := role(s); r {
	case roleAll, roleAPI, roleWorker, roleScheduler:
		return r, nil
	}

	return "", fmt.Errorf(
		"invalid -role %q (want all|api|worker|scheduler)", s,
	)
}

// ==============================
// 组件归属
// ==============================

// startsHTTP 表示是否监听 HTTP 端口。
// 只有 api / all 会监听。
func (r role) startsHTTP() bool {
	return r == roleAll || r == roleAPI
}

// startsOutbox 表示是否运行 Outbox Publisher。
func (r role) startsOutbox() bool {
	return r == roleAll || r == roleAPI
}

// startsPollingWorkers 表示是否运行 MySQL 轮询 Worker。
func (r role) startsPollingWorkers() bool {
	return r == roleAll || r == roleWorker
}

// startsConsumers 表示是否运行 RabbitMQ Consumer。
func (r role) startsConsumers() bool {
	return r == roleAll || r == roleWorker
}

// startsRecovery 表示是否运行租约过期恢复。
func (r role) startsRecovery() bool {
	return r == roleAll || r == roleScheduler
}

// resolveInstanceID 返回可识别的实例 ID：
// 优先使用 TASKFLOW_INSTANCE_ID，否则使用 hostname-pid。
func resolveInstanceID() string {
	if id := os.Getenv("TASKFLOW_INSTANCE_ID"); id != "" {
		return id
	}

	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}

	return fmt.Sprintf("%s-%d", host, os.Getpid())
}
