// Package config 负责加载并校验进程配置。
package config

import (
	"errors"
	"fmt"
	"os"

	"github.com/joho/godotenv"
)

// Config 是进程启动所需的全部配置。
type Config struct {
	DSN         string
	Port        string
	AMQPURL     string
	MetricsAddr string
}

// Load 读取 .env（如果存在）和环境变量。
func Load() (Config, error) {
	if err := godotenv.Load(); err != nil &&
		!errors.Is(err, os.ErrNotExist) {
		return Config{}, fmt.Errorf("load .env: %w", err)
	}

	cfg := Config{
		DSN:         os.Getenv("TASKFLOW_DSN"),
		Port:        os.Getenv("TASKFLOW_PORT"),
		AMQPURL:     os.Getenv("TASKFLOW_AMQP_URL"),
		MetricsAddr: os.Getenv("TASKFLOW_METRICS_ADDR"),
	}

	if cfg.DSN == "" {
		return Config{}, errors.New("TASKFLOW_DSN is required")
	}

	if cfg.Port == "" {
		cfg.Port = "8080"
	}

	if cfg.MetricsAddr == "" {
		cfg.MetricsAddr = ":9090"
	}

	return cfg, nil
}
