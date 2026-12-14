package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// DefaultSessionCookieName is used by the HTTP layer and tests.
	DefaultSessionCookieName = "taskflow_session"

	sessionKeyPrefix = "taskflow:session:"
	sessionIDBytes   = 32
)

var (
	// ErrSessionNotFound means the cookie has no live server-side session.
	ErrSessionNotFound = errors.New("session not found")
	// ErrUnavailable means Redis could not answer. Callers should return 503,
	// not treat the browser as logged out.
	ErrUnavailable = errors.New("auth store unavailable")
)

// RedisSessions stores session id -> user id in Redis with a fixed TTL.
type RedisSessions struct {
	client *redis.Client
	ttl    time.Duration
}

// NewRedisSessions wraps a Redis client.
func NewRedisSessions(client *redis.Client, ttl time.Duration) *RedisSessions {
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	return &RedisSessions{client: client, ttl: ttl}
}

// Create generates 256 bits of randomness and persists the session.
func (s *RedisSessions) Create(
	ctx context.Context,
	userID int64,
) (string, error) {
	raw := make([]byte, sessionIDBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	sessionID := hex.EncodeToString(raw)

	if err := s.client.Set(
		ctx,
		sessionKeyPrefix+sessionID,
		strconv.FormatInt(userID, 10),
		s.ttl,
	).Err(); err != nil {
		return "", fmt.Errorf("%w: %v", ErrUnavailable, err)
	}

	return sessionID, nil
}

// Get returns the user id for a live session.
func (s *RedisSessions) Get(
	ctx context.Context,
	sessionID string,
) (int64, error) {
	if sessionID == "" {
		return 0, ErrSessionNotFound
	}

	value, err := s.client.Get(ctx, sessionKeyPrefix+sessionID).Result()
	if errors.Is(err, redis.Nil) {
		return 0, ErrSessionNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}

	userID, err := strconv.ParseInt(value, 10, 64)
	if err != nil || userID <= 0 {
		return 0, ErrSessionNotFound
	}

	return userID, nil
}

// Delete removes a session; missing sessions are not an error.
func (s *RedisSessions) Delete(
	ctx context.Context,
	sessionID string,
) error {
	if sessionID == "" {
		return nil
	}

	if err := s.client.Del(ctx, sessionKeyPrefix+sessionID).Err(); err != nil {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	return nil
}
