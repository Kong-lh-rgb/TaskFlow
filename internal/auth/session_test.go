package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRedisSessionsLifecycle(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { client.Close() })

	sessions := NewRedisSessions(client, time.Minute)

	sessionID, err := sessions.Create(context.Background(), 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(sessionID) != 64 {
		t.Fatalf("session id should be 64 hex chars, got %d", len(sessionID))
	}

	userID, err := sessions.Get(context.Background(), sessionID)
	if err != nil || userID != 42 {
		t.Fatalf("get: userID=%d err=%v", userID, err)
	}

	if err := sessions.Delete(context.Background(), sessionID); err != nil {
		t.Fatal(err)
	}
	if _, err := sessions.Get(context.Background(), sessionID); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound, got %v", err)
	}
}

func TestRedisSessionsExpire(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { client.Close() })

	sessions := NewRedisSessions(client, time.Second)
	sessionID, err := sessions.Create(context.Background(), 7)
	if err != nil {
		t.Fatal(err)
	}

	mr.FastForward(2 * time.Second)

	if _, err := sessions.Get(context.Background(), sessionID); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected expired session, got %v", err)
	}
}

func TestRedisSessionsUnavailable(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { client.Close() })

	sessions := NewRedisSessions(client, time.Minute)
	mr.Close()

	if _, err := sessions.Create(context.Background(), 1); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable, got %v", err)
	}
}
