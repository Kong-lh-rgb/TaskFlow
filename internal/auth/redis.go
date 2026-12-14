package auth

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisOptions mirrors the subset of go-redis configuration TaskFlow uses.
type RedisOptions struct {
	Addr         string
	Password     string
	DB           int
	PoolSize     int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// NewRedisClient builds a client with bounded pool and I/O timeouts.
// It does not require the server to be reachable at construction time;
// callers log a warning and expose the health state through metrics.
func NewRedisClient(opt RedisOptions) *redis.Client {
	if opt.PoolSize <= 0 {
		opt.PoolSize = 20
	}
	if opt.DialTimeout <= 0 {
		opt.DialTimeout = 2 * time.Second
	}
	if opt.ReadTimeout <= 0 {
		opt.ReadTimeout = 2 * time.Second
	}
	if opt.WriteTimeout <= 0 {
		opt.WriteTimeout = 2 * time.Second
	}

	return redis.NewClient(&redis.Options{
		Addr:         opt.Addr,
		Password:     opt.Password,
		DB:           opt.DB,
		PoolSize:     opt.PoolSize,
		DialTimeout:  opt.DialTimeout,
		ReadTimeout:  opt.ReadTimeout,
		WriteTimeout: opt.WriteTimeout,
	})
}

// Ping checks Redis with a short independent deadline.
func Ping(ctx context.Context, client *redis.Client, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}

	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return client.Ping(checkCtx).Err()
}
