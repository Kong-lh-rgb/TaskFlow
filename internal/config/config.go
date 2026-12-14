// Package config 负责加载并校验进程配置。
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

const (
	// Worker 空闲时的初始认领间隔与退避上限。
	defaultWorkerIdleMin = 100 * time.Millisecond
	defaultWorkerIdleMax = time.Second

	// 数据库错误时的初始重试间隔与退避上限。
	defaultWorkerErrorMin = 200 * time.Millisecond
	defaultWorkerErrorMax = 5 * time.Second
)

// Config 是进程启动所需的全部配置。
type Config struct {
	DSN         string
	Port        string
	AMQPURL     string
	MetricsAddr string

	// 前端/Dashboard 使用的报告根目录与 Prometheus 代理地址。
	ReportDir     string
	PrometheusURL string

	// V3: Redis sessions / rate limiting.
	RedisAddr         string
	RedisPassword     string
	RedisDB           int
	RedisPoolSize     int
	RedisDialTimeout  time.Duration
	RedisReadTimeout  time.Duration
	RedisWriteTimeout time.Duration

	SessionTTL        time.Duration
	SessionCookieName string
	CookieSecure      bool
	AllowedOrigins    []string

	TaskRateLimitPerMinute         int
	DeepResearchRateLimitPerMinute int
	AuthIPRateLimitPerMinute       int
	AuthEmailRateLimitPerMinute    int

	WorkerIdleMin  time.Duration
	WorkerIdleMax  time.Duration
	WorkerErrorMin time.Duration
	WorkerErrorMax time.Duration

	// deep-research V1：Python Runner 的宿主机配置。
	// 四个路径全空表示不启用；配置时要求全部齐全。
	ResearchPython     string
	ResearchRunner     string
	ResearchWorkdir    string
	ResearchReportsDir string
	ResearchTimeout    time.Duration
	ResearchGrace      time.Duration

	// deep-research V2：远程 Python Execution Node。
	RemoteResearch      bool
	ResearchNodeAddr    string
	ResearchNodeID      string
	RemoteReportsDir    string
	RemoteRPCTimeout    time.Duration
	RemotePollInterval  time.Duration
	RemoteJobTimeout    time.Duration
	RemoteCancelTimeout time.Duration
}

// Load 读取 .env（如果存在）和环境变量。
func Load() (Config, error) {
	if err := godotenv.Load(); err != nil &&
		!errors.Is(err, os.ErrNotExist) {
		return Config{}, fmt.Errorf("load .env: %w", err)
	}

	cfg := Config{
		DSN:           os.Getenv("TASKFLOW_DSN"),
		Port:          os.Getenv("TASKFLOW_PORT"),
		AMQPURL:       os.Getenv("TASKFLOW_AMQP_URL"),
		MetricsAddr:   os.Getenv("TASKFLOW_METRICS_ADDR"),
		ReportDir:     os.Getenv("TASKFLOW_REPORT_DIR"),
		PrometheusURL: os.Getenv("TASKFLOW_PROMETHEUS_URL"),

		RedisAddr:         envOr("TASKFLOW_REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:     os.Getenv("TASKFLOW_REDIS_PASSWORD"),
		SessionCookieName: envOr("TASKFLOW_COOKIE_NAME", "taskflow_session"),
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

	var err error

	if cfg.RedisDB, err = intEnv("TASKFLOW_REDIS_DB", 0); err != nil {
		return Config{}, err
	}
	if cfg.RedisPoolSize, err = intEnv("TASKFLOW_REDIS_POOL_SIZE", 20); err != nil {
		return Config{}, err
	}
	if cfg.RedisDialTimeout, err = durationEnv(
		"TASKFLOW_REDIS_DIAL_TIMEOUT", 2*time.Second,
	); err != nil {
		return Config{}, err
	}
	if cfg.RedisReadTimeout, err = durationEnv(
		"TASKFLOW_REDIS_READ_TIMEOUT", 2*time.Second,
	); err != nil {
		return Config{}, err
	}
	if cfg.RedisWriteTimeout, err = durationEnv(
		"TASKFLOW_REDIS_WRITE_TIMEOUT", 2*time.Second,
	); err != nil {
		return Config{}, err
	}
	if cfg.SessionTTL, err = durationEnv(
		"TASKFLOW_SESSION_TTL", 7*24*time.Hour,
	); err != nil {
		return Config{}, err
	}
	if cfg.CookieSecure, err = boolEnv("TASKFLOW_COOKIE_SECURE", false); err != nil {
		return Config{}, err
	}
	if cfg.TaskRateLimitPerMinute, err = intEnv(
		"TASKFLOW_RATE_LIMIT_TASKS_PER_MINUTE", 30,
	); err != nil {
		return Config{}, err
	}
	if cfg.DeepResearchRateLimitPerMinute, err = intEnv(
		"TASKFLOW_RATE_LIMIT_DEEP_RESEARCH_PER_MINUTE", 5,
	); err != nil {
		return Config{}, err
	}
	if cfg.AuthIPRateLimitPerMinute, err = intEnv(
		"TASKFLOW_AUTH_IP_LIMIT_PER_MINUTE", 20,
	); err != nil {
		return Config{}, err
	}
	if cfg.AuthEmailRateLimitPerMinute, err = intEnv(
		"TASKFLOW_AUTH_EMAIL_LIMIT_PER_MINUTE", 10,
	); err != nil {
		return Config{}, err
	}

	origins := envOr(
		"TASKFLOW_ALLOWED_ORIGINS",
		"http://127.0.0.1:5173,http://localhost:5173",
	)
	for _, origin := range strings.Split(origins, ",") {
		origin = strings.TrimSpace(origin)
		if origin != "" {
			cfg.AllowedOrigins = append(cfg.AllowedOrigins, origin)
		}
	}
	if len(cfg.AllowedOrigins) == 0 {
		return Config{}, errors.New(
			"TASKFLOW_ALLOWED_ORIGINS must list at least one origin",
		)
	}

	if cfg.TaskRateLimitPerMinute <= 0 ||
		cfg.DeepResearchRateLimitPerMinute <= 0 ||
		cfg.AuthIPRateLimitPerMinute <= 0 ||
		cfg.AuthEmailRateLimitPerMinute <= 0 {
		return Config{}, errors.New("rate limits must be > 0")
	}

	cfg.WorkerIdleMin, err = durationEnv(
		"TASKFLOW_WORKER_IDLE_MIN", defaultWorkerIdleMin,
	)
	if err != nil {
		return Config{}, err
	}

	cfg.WorkerIdleMax, err = durationEnv(
		"TASKFLOW_WORKER_IDLE_MAX", defaultWorkerIdleMax,
	)
	if err != nil {
		return Config{}, err
	}

	cfg.WorkerErrorMin, err = durationEnv(
		"TASKFLOW_WORKER_ERROR_MIN", defaultWorkerErrorMin,
	)
	if err != nil {
		return Config{}, err
	}

	cfg.WorkerErrorMax, err = durationEnv(
		"TASKFLOW_WORKER_ERROR_MAX", defaultWorkerErrorMax,
	)
	if err != nil {
		return Config{}, err
	}

	if cfg.WorkerIdleMax < cfg.WorkerIdleMin {
		return Config{}, fmt.Errorf(
			"TASKFLOW_WORKER_IDLE_MAX (%s) must be >= TASKFLOW_WORKER_IDLE_MIN (%s)",
			cfg.WorkerIdleMax, cfg.WorkerIdleMin,
		)
	}

	if cfg.WorkerErrorMax < cfg.WorkerErrorMin {
		return Config{}, fmt.Errorf(
			"TASKFLOW_WORKER_ERROR_MAX (%s) must be >= TASKFLOW_WORKER_ERROR_MIN (%s)",
			cfg.WorkerErrorMax, cfg.WorkerErrorMin,
		)
	}

	cfg.ResearchPython = os.Getenv("TASKFLOW_RESEARCH_PYTHON")
	cfg.ResearchRunner = os.Getenv("TASKFLOW_RESEARCH_RUNNER")
	cfg.ResearchWorkdir = os.Getenv("TASKFLOW_RESEARCH_WORKDIR")
	cfg.ResearchReportsDir = os.Getenv("TASKFLOW_RESEARCH_REPORTS_DIR")

	cfg.ResearchTimeout, err = durationEnv(
		"TASKFLOW_RESEARCH_TIMEOUT", 10*time.Minute,
	)
	if err != nil {
		return Config{}, err
	}

	cfg.ResearchGrace, err = durationEnv(
		"TASKFLOW_RESEARCH_GRACE", 5*time.Second,
	)
	if err != nil {
		return Config{}, err
	}

	paths := []struct {
		name  string
		value string
	}{
		{"TASKFLOW_RESEARCH_PYTHON", cfg.ResearchPython},
		{"TASKFLOW_RESEARCH_RUNNER", cfg.ResearchRunner},
		{"TASKFLOW_RESEARCH_WORKDIR", cfg.ResearchWorkdir},
		{"TASKFLOW_RESEARCH_REPORTS_DIR", cfg.ResearchReportsDir},
	}

	configured := false
	for _, p := range paths {
		if p.value != "" {
			configured = true
			break
		}
	}

	if configured {
		for _, p := range paths {
			if p.value == "" {
				return Config{}, fmt.Errorf(
					"%s is required when deep-research is configured",
					p.name,
				)
			}
		}
	}

	cfg.RemoteResearch, err = boolEnv(
		"TASKFLOW_REMOTE_RESEARCH", false,
	)
	if err != nil {
		return Config{}, err
	}

	cfg.ResearchNodeAddr = os.Getenv("TASKFLOW_RESEARCH_NODE_ADDR")
	cfg.ResearchNodeID = os.Getenv("TASKFLOW_RESEARCH_NODE_ID")
	cfg.RemoteReportsDir = os.Getenv("TASKFLOW_REMOTE_REPORTS_DIR")

	cfg.RemoteRPCTimeout, err = durationEnv(
		"TASKFLOW_REMOTE_RPC_TIMEOUT", 10*time.Second,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.RemotePollInterval, err = durationEnv(
		"TASKFLOW_REMOTE_POLL_INTERVAL", 2*time.Second,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.RemoteJobTimeout, err = durationEnv(
		"TASKFLOW_REMOTE_JOB_TIMEOUT", 10*time.Minute,
	)
	if err != nil {
		return Config{}, err
	}
	cfg.RemoteCancelTimeout, err = durationEnv(
		"TASKFLOW_REMOTE_CANCEL_TIMEOUT", 5*time.Second,
	)
	if err != nil {
		return Config{}, err
	}

	if cfg.RemoteResearch {
		switch {
		case cfg.ResearchNodeAddr == "":
			return Config{}, errors.New(
				"TASKFLOW_RESEARCH_NODE_ADDR is required when remote research is enabled",
			)
		case cfg.ResearchNodeID == "":
			return Config{}, errors.New(
				"TASKFLOW_RESEARCH_NODE_ID is required when remote research is enabled",
			)
		case cfg.RemoteReportsDir == "":
			return Config{}, errors.New(
				"TASKFLOW_REMOTE_REPORTS_DIR is required when remote research is enabled",
			)
		}
	}

	return cfg, nil
}

func durationEnv(name string, fallback time.Duration) (time.Duration, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}

	value, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a valid duration: %w", name, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("%s must be > 0", name)
	}

	return value, nil
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func intEnv(name string, fallback int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}

	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", name, err)
	}

	return value, nil
}

func boolEnv(name string, fallback bool) (bool, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}

	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", name, err)
	}

	return value, nil
}
