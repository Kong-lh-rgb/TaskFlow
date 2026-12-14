package integration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"taskflow/internal/auth"
	"taskflow/internal/httpapi"
)

// testServerCookies maps a test server URL to the session cookie that
// doHTTPRequest/doPostTask attach automatically.
var testServerCookies sync.Map

type authTestServer struct {
	*httptest.Server
	Sessions   *auth.RedisSessions
	Service    *auth.Service
	Redis      *miniredis.Miniredis
	RedisClient *redis.Client
	CookieName string
}

// newAuthTestServer starts an httptest server with real auth services backed
// by miniredis. mutate can lower limits for rate-limit tests.
func newAuthTestServer(
	t *testing.T,
	env *testEnv,
	mutate func(*httpapi.AuthConfig),
	opts ...httpapi.Option,
) *authTestServer {
	t.Helper()

	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { client.Close() })

	sessions := auth.NewRedisSessions(client, time.Hour)
	limiter := auth.NewRedisLimiter(client)
	service := auth.NewService(env.store, sessions, time.Hour)

	authCfg := httpapi.AuthConfig{
		Service:                        service,
		Limiter:                        limiter,
		CookieName:                     auth.DefaultSessionCookieName,
		CookieSecure:                   false,
		SessionTTL:                     time.Hour,
		AllowedOrigins:                 []string{"http://127.0.0.1:5173"},
		TaskRateLimitPerMinute:         1000,
		DeepResearchRateLimitPerMinute: 1000,
		AuthIPRateLimitPerMinute:       1000,
		AuthEmailRateLimitPerMinute:    1000,
	}
	if mutate != nil {
		mutate(&authCfg)
	}

	opts = append(opts, httpapi.WithAuth(authCfg))
	srv := httptest.NewServer(httpapi.New(env.store, opts...).Routes())
	t.Cleanup(srv.Close)

	return &authTestServer{
		Server:      srv,
		Sessions:    sessions,
		Service:     service,
		Redis:       mr,
		RedisClient: client,
		CookieName:  authCfg.CookieName,
	}
}

// cookie creates a session for userID and returns a Cookie header value.
func (s *authTestServer) cookie(t *testing.T, userID int64) string {
	t.Helper()

	sessionID, err := s.Sessions.Create(context.Background(), userID)
	if err != nil {
		t.Fatalf("创建测试 Session 失败: %v", err)
	}

	return s.CookieName + "=" + sessionID
}

// newTestServer keeps the existing test call sites working: it creates an
// authenticated server and registers the fixture user's cookie.
func newTestServer(
	t *testing.T,
	env *testEnv,
	opts ...httpapi.Option,
) *httptest.Server {
	t.Helper()

	authSrv := newAuthTestServer(t, env, nil, opts...)
	testServerCookies.Store(
		authSrv.URL, authSrv.cookie(t, env.userID),
	)
	return authSrv.Server
}

func applyTestCookie(req *http.Request) {
	base := requestBaseURL(req.URL)
	if value, ok := testServerCookies.Load(base); ok {
		req.Header.Set("Cookie", value.(string))
	}
}

func requestBaseURL(u *url.URL) string {
	return u.Scheme + "://" + u.Host
}
