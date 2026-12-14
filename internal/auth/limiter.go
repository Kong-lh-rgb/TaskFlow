package auth

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Decision is the outcome of one rate-limit check.
type Decision struct {
	Allowed    bool
	Count      int64
	RetryAfter time.Duration
}

// Limiter implements an atomic fixed-window counter.
type Limiter interface {
	Allow(
		ctx context.Context,
		key string,
		limit int,
		window time.Duration,
	) (Decision, error)
}

const (
	rateLimitPrefix = "taskflow:ratelimit:"

	// INCR is atomic; the first increment owns the expiry.
	// The key already contains the window bucket, so no read-modify-write
	// race can let concurrent callers exceed the limit.
	allowScript = `
local current = redis.call('INCR', KEYS[1])
if current == 1 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
local ttl = redis.call('PTTL', KEYS[1])
return {current, ttl}
`
)

// RedisLimiter uses a Lua script so counting and expiry are one operation.
type RedisLimiter struct {
	client *redis.Client
	script *redis.Script
}

// NewRedisLimiter wraps a Redis client.
func NewRedisLimiter(client *redis.Client) *RedisLimiter {
	return &RedisLimiter{
		client: client,
		script: redis.NewScript(allowScript),
	}
}

// Allow increments the fixed-window bucket and reports whether this request
// is within the limit. Windows are aligned to the Unix epoch and reset
// sharply at each boundary.
func (l *RedisLimiter) Allow(
	ctx context.Context,
	key string,
	limit int,
	window time.Duration,
) (Decision, error) {
	if window <= 0 {
		window = time.Minute
	}
	if limit <= 0 {
		return Decision{Allowed: true}, nil
	}

	now := time.Now()
	windowStart := now.Truncate(window)
	redisKey := rateLimitPrefix + key + ":" +
		strconv.FormatInt(windowStart.Unix(), 10)

	ttl := windowStart.Add(window).Sub(now)
	if ttl <= 0 {
		ttl = window
	}

	values, err := l.script.Run(
		ctx,
		l.client,
		[]string{redisKey},
		ttl.Milliseconds(),
	).Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}

	if len(values) != 2 {
		return Decision{}, fmt.Errorf(
			"%w: unexpected rate limiter reply", ErrUnavailable,
		)
	}

	count, ok := values[0].(int64)
	if !ok {
		return Decision{}, fmt.Errorf(
			"%w: unexpected rate limiter counter", ErrUnavailable,
		)
	}

	ttlMillis, ok := values[1].(int64)
	if !ok {
		return Decision{}, fmt.Errorf(
			"%w: unexpected rate limiter ttl", ErrUnavailable,
		)
	}
	if ttlMillis < 0 {
		ttlMillis = 0
	}

	return Decision{
		Allowed:    count <= int64(limit),
		Count:      count,
		RetryAfter: time.Duration(ttlMillis) * time.Millisecond,
	}, nil
}
