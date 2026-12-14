package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"taskflow/internal/auth"
	"taskflow/internal/httpapi"
	"taskflow/internal/task"
)

type authHTTPResponse struct {
	Status  int
	Header  http.Header
	Body    string
	Cookies []*http.Cookie
}

func doAuthRequestRaw(
	base string,
	cookie string,
	method string,
	path string,
	key string,
	body string,
	origin string,
) (authHTTPResponse, error) {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}

	req, err := http.NewRequest(method, base+path, reader)
	if err != nil {
		return authHTTPResponse{}, err
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if cookie != "" {
		req.Header.Set("Cookie", cookie)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}

	resp, err := testHTTPClient.Do(req)
	if err != nil {
		return authHTTPResponse{}, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return authHTTPResponse{}, err
	}

	return authHTTPResponse{
		Status:  resp.StatusCode,
		Header:  resp.Header,
		Body:    string(data),
		Cookies: resp.Cookies(),
	}, nil
}

func doAuthRequest(
	t *testing.T,
	base string,
	cookie string,
	method string,
	path string,
	key string,
	body string,
	origin string,
) authHTTPResponse {
	t.Helper()

	resp, err := doAuthRequestRaw(
		base, cookie, method, path, key, body, origin,
	)
	if err != nil {
		t.Fatalf("%s %s 失败: %v", method, path, err)
	}
	return resp
}

func createTaskBody(name string, description string) string {
	payload, _ := json.Marshal(map[string]string{
		"name":        name,
		"description": description,
	})
	return string(payload)
}

func cleanupUser(t *testing.T, env *testEnv, userID int64) {
	t.Helper()

	t.Cleanup(func() {
		_, _ = env.db.Exec(`
			DELETE o FROM outbox_events o
			JOIN tasks t ON t.id = o.task_id
			WHERE t.user_id = ?
		`, userID)
		_, _ = env.db.Exec(
			"DELETE FROM idempotency_records WHERE user_id = ?", userID,
		)
		_, _ = env.db.Exec("DELETE FROM tasks WHERE user_id = ?", userID)
		_, _ = env.db.Exec("DELETE FROM users WHERE id = ?", userID)
	})
}

func TestV3RegisterLoginFlow(t *testing.T) {
	env := newTestEnv(t)
	server := newAuthTestServer(t, env, nil)
	email := fmt.Sprintf("v3-flow-%d@example.com", time.Now().UnixNano())
	password := "correct-horse-123"

	register := doAuthRequest(
		t, server.URL, "", http.MethodPost, "/auth/register", "",
		fmt.Sprintf(`{"email":%q,"password":%q}`, email, password),
		"",
	)
	if register.Status != http.StatusCreated {
		t.Fatalf("register: %d %s", register.Status, register.Body)
	}

	setCookie := register.Header.Get("Set-Cookie")
	for _, attr := range []string{
		"HttpOnly", "SameSite=Lax", "Path=/", "Max-Age=",
	} {
		if !strings.Contains(setCookie, attr) {
			t.Fatalf("Set-Cookie missing %s: %s", attr, setCookie)
		}
	}
	if strings.Contains(setCookie, "Secure") {
		t.Fatalf("test HTTP cookie must not be Secure: %s", setCookie)
	}

	cookie := ""
	for _, c := range register.Cookies {
		if c.Name == server.CookieName {
			cookie = c.Name + "=" + c.Value
			break
		}
	}
	if cookie == "" {
		t.Fatal("register did not set a session cookie")
	}

	user, err := env.store.GetUserByEmail(context.Background(), email)
	if err != nil {
		t.Fatal(err)
	}
	cleanupUser(t, env, user.ID)

	me := doAuthRequest(
		t, server.URL, cookie, http.MethodGet, "/auth/me", "", "", "",
	)
	if me.Status != http.StatusOK {
		t.Fatalf("me: %d %s", me.Status, me.Body)
	}
	var meUser struct {
		ID    int64  `json:"id"`
		Email string `json:"email"`
	}
	if err := json.Unmarshal([]byte(me.Body), &meUser); err != nil {
		t.Fatal(err)
	}
	if meUser.ID != user.ID || meUser.Email != email {
		t.Fatalf("me mismatch: %+v", meUser)
	}
	if strings.Contains(me.Body, "password_hash") {
		t.Fatal("auth response leaked password hash")
	}

	// Duplicate registration is a 409.
	duplicate := doAuthRequest(
		t, server.URL, "", http.MethodPost, "/auth/register", "",
		fmt.Sprintf(`{"email":%q,"password":%q}`, email, password),
		"",
	)
	if duplicate.Status != http.StatusConflict {
		t.Fatalf("duplicate register: %d %s", duplicate.Status, duplicate.Body)
	}

	// Unknown email and wrong password share the same 401 body.
	wrongPassword := doAuthRequest(
		t, server.URL, "", http.MethodPost, "/auth/login", "",
		fmt.Sprintf(`{"email":%q,"password":"wrong-password"}`, email),
		"",
	)
	unknownEmail := doAuthRequest(
		t, server.URL, "", http.MethodPost, "/auth/login", "",
		fmt.Sprintf(`{"email":%q,"password":"wrong-password"}`, "missing-"+email),
		"",
	)
	if wrongPassword.Status != http.StatusUnauthorized ||
		unknownEmail.Status != http.StatusUnauthorized ||
		wrongPassword.Body != unknownEmail.Body {
		t.Fatalf(
			"login errors differ: %d %q vs %d %q",
			wrongPassword.Status, wrongPassword.Body,
			unknownEmail.Status, unknownEmail.Body,
		)
	}

	login := doAuthRequest(
		t, server.URL, "", http.MethodPost, "/auth/login", "",
		fmt.Sprintf(`{"email":%q,"password":%q}`, email, password),
		"",
	)
	if login.Status != http.StatusOK {
		t.Fatalf("login: %d %s", login.Status, login.Body)
	}
	loginCookie := ""
	for _, c := range login.Cookies {
		if c.Name == server.CookieName {
			loginCookie = c.Name + "=" + c.Value
		}
	}
	if loginCookie == "" || loginCookie == cookie {
		t.Fatal("login must issue a fresh session")
	}

	logout := doAuthRequest(
		t, server.URL, loginCookie, http.MethodPost, "/auth/logout", "", "", "",
	)
	if logout.Status != http.StatusNoContent {
		t.Fatalf("logout: %d %s", logout.Status, logout.Body)
	}
	after := doAuthRequest(
		t, server.URL, loginCookie, http.MethodGet, "/auth/me", "", "", "",
	)
	if after.Status != http.StatusUnauthorized {
		t.Fatalf("me after logout: %d %s", after.Status, after.Body)
	}

	// The session issued at registration is independent and still valid.
	stillValid := doAuthRequest(
		t, server.URL, cookie, http.MethodGet, "/auth/me", "", "", "",
	)
	if stillValid.Status != http.StatusOK {
		t.Fatalf("original session: %d %s", stillValid.Status, stillValid.Body)
	}
}

func TestV3TaskIsolationAndIdempotencyScope(t *testing.T) {
	env := newTestEnv(t)
	server := newAuthTestServer(t, env, nil)
	base := server.URL
	cookieA := server.cookie(t, env.userID)

	// A second account with a separate session.
	userB, err := env.store.CreateUser(
		context.Background(),
		fmt.Sprintf("v3-b-%d@example.com", time.Now().UnixNano()),
		"!locked",
	)
	if err != nil {
		t.Fatal(err)
	}
	cleanupUser(t, env, userB.ID)
	cookieB := server.cookie(t, userB.ID)

	key := uniqueKey(t)
	body := createTaskBody("prime-count", "1000")

	respA := doAuthRequest(
		t, base, cookieA, http.MethodPost, "/tasks", key, body, "",
	)
	if respA.Status != http.StatusCreated {
		t.Fatalf("A create: %d %s", respA.Status, respA.Body)
	}
	var createdA task.Task
	if err := json.Unmarshal([]byte(respA.Body), &createdA); err != nil {
		t.Fatal(err)
	}
	cleanupTaskByID(t, env, createdA.ID)

	// Same user, same key, same body: replay without a new task.
	replay := doAuthRequest(
		t, base, cookieA, http.MethodPost, "/tasks", key, body, "",
	)
	if replay.Status != http.StatusOK {
		t.Fatalf("A replay: %d %s", replay.Status, replay.Body)
	}
	var replayed task.Task
	if err := json.Unmarshal([]byte(replay.Body), &replayed); err != nil {
		t.Fatal(err)
	}
	if replayed.ID != createdA.ID {
		t.Fatalf("replay id=%d want %d", replayed.ID, createdA.ID)
	}

	// Same user, same key, different body: 422.
	conflict := doAuthRequest(
		t, base, cookieA, http.MethodPost, "/tasks", key,
		createTaskBody("prime-count", "2000"), "",
	)
	if conflict.Status != http.StatusUnprocessableEntity {
		t.Fatalf("conflict: %d %s", conflict.Status, conflict.Body)
	}

	// Different user, same key: independent record and a new task.
	respB := doAuthRequest(
		t, base, cookieB, http.MethodPost, "/tasks", key, body, "",
	)
	if respB.Status != http.StatusCreated {
		t.Fatalf("B create with same key: %d %s", respB.Status, respB.Body)
	}
	var createdB task.Task
	if err := json.Unmarshal([]byte(respB.Body), &createdB); err != nil {
		t.Fatal(err)
	}
	if createdB.ID == createdA.ID {
		t.Fatal("different users must not share the idempotent task")
	}

	// B cannot read A's task, execution or report.
	for _, path := range []string{
		"/tasks/" + strconv.FormatInt(createdA.ID, 10),
		"/tasks/" + strconv.FormatInt(createdA.ID, 10) + "/execution",
		"/tasks/" + strconv.FormatInt(createdA.ID, 10) + "/report",
	} {
		got := doAuthRequest(
			t, base, cookieB, http.MethodGet, path, "", "", "",
		)
		if got.Status != http.StatusNotFound {
			t.Fatalf("B GET %s: status=%d body=%s", path, got.Status, got.Body)
		}
	}

	// A can read it.
	own := doAuthRequest(
		t, base, cookieA, http.MethodGet,
		"/tasks/"+strconv.FormatInt(createdA.ID, 10), "", "", "",
	)
	if own.Status != http.StatusOK {
		t.Fatalf("A GET own task: %d %s", own.Status, own.Body)
	}

	// List is user-scoped in SQL.
	listB := doAuthRequest(
		t, base, cookieB, http.MethodGet, "/tasks", "", "", "",
	)
	if listB.Status != http.StatusOK {
		t.Fatalf("B list: %d %s", listB.Status, listB.Body)
	}
	var tasksB []task.Task
	if err := json.Unmarshal([]byte(listB.Body), &tasksB); err != nil {
		t.Fatal(err)
	}
	for _, item := range tasksB {
		if item.ID == createdA.ID {
			t.Fatal("B task list leaked A's task")
		}
	}
}

func TestV3HistoricalTasksStayWithLegacyOwner(t *testing.T) {
	env := newTestEnv(t)

	var legacyID int64
	if err := env.db.QueryRow(`
		SELECT id FROM users WHERE email = 'legacy-owner@taskflow.internal'
	`).Scan(&legacyID); err != nil {
		t.Fatalf("legacy owner missing: %v", err)
	}

	name := uniqueName(t)
	result, err := env.db.Exec(`
		INSERT INTO tasks (user_id, name, description, status)
		VALUES (?, ?, 'legacy', 'pending')
	`, legacyID, name)
	if err != nil {
		t.Fatal(err)
	}
	legacyTaskID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = env.db.Exec("DELETE FROM tasks WHERE id = ?", legacyTaskID)
	})

	server := newAuthTestServer(t, env, nil)
	cookie := server.cookie(t, env.userID)

	got := doAuthRequest(
		t, server.URL, cookie, http.MethodGet,
		"/tasks/"+strconv.FormatInt(legacyTaskID, 10), "", "", "",
	)
	if got.Status != http.StatusNotFound {
		t.Fatalf("new user read legacy task: status=%d", got.Status)
	}

	list := doAuthRequest(
		t, server.URL, cookie, http.MethodGet, "/tasks", "", "", "",
	)
	if list.Status != http.StatusOK {
		t.Fatalf("list: %d %s", list.Status, list.Body)
	}
	var tasks []task.Task
	if err := json.Unmarshal([]byte(list.Body), &tasks); err != nil {
		t.Fatal(err)
	}
	for _, item := range tasks {
		if item.ID == legacyTaskID {
			t.Fatal("legacy task visible to a new user")
		}
	}
}

func TestV3TaskRateLimitAndReplay(t *testing.T) {
	env := newTestEnv(t)
	server := newAuthTestServer(t, env, func(cfg *httpapi.AuthConfig) {
		cfg.TaskRateLimitPerMinute = 2
		cfg.DeepResearchRateLimitPerMinute = 1
	})
	cookie := server.cookie(t, env.userID)

	body := createTaskBody("prime-count", "1000")
	first := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/tasks",
		uniqueKey(t), body, "",
	)
	if first.Status != http.StatusCreated {
		t.Fatalf("first: %d %s", first.Status, first.Body)
	}
	var firstTask task.Task
	if err := json.Unmarshal([]byte(first.Body), &firstTask); err != nil {
		t.Fatal(err)
	}
	cleanupTaskByID(t, env, firstTask.ID)

	key := uniqueKey(t)
	second := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/tasks", key, body, "",
	)
	if second.Status != http.StatusCreated {
		t.Fatalf("second: %d %s", second.Status, second.Body)
	}

	// Third unique key is over the normal-task limit.
	third := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/tasks",
		uniqueKey(t), body, "",
	)
	if third.Status != http.StatusTooManyRequests {
		t.Fatalf("third: %d %s", third.Status, third.Body)
	}
	if retry := third.Header.Get("Retry-After"); retry == "" {
		t.Fatal("429 missing Retry-After")
	}

	// Replaying the accepted key does not consume another slot.
	replay := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/tasks", key, body, "",
	)
	if replay.Status != http.StatusOK {
		t.Fatalf("replay after limit: %d %s", replay.Status, replay.Body)
	}

	// Deep research has its own bucket: first allowed, second 429.
	deepBody := createTaskBody("deep-research", `{"query":"x","report_type":"research_report"}`)
	deepKey := uniqueKey(t)
	deepFirst := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/tasks", deepKey, deepBody, "",
	)
	if deepFirst.Status != http.StatusCreated {
		t.Fatalf("deep first: %d %s", deepFirst.Status, deepFirst.Body)
	}
	var deepTask task.Task
	if err := json.Unmarshal([]byte(deepFirst.Body), &deepTask); err != nil {
		t.Fatal(err)
	}
	cleanupTaskByID(t, env, deepTask.ID)

	deepSecond := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/tasks",
		uniqueKey(t), deepBody, "",
	)
	if deepSecond.Status != http.StatusTooManyRequests {
		t.Fatalf("deep second: %d %s", deepSecond.Status, deepSecond.Body)
	}
}

func TestV3ConcurrentCreatesDoNotExceedWindow(t *testing.T) {
	env := newTestEnv(t)
	server := newAuthTestServer(t, env, func(cfg *httpapi.AuthConfig) {
		cfg.TaskRateLimitPerMinute = 5
	})
	cookie := server.cookie(t, env.userID)

	const requests = 30
	var created, limited atomic.Int64
	var wg sync.WaitGroup
	var mu sync.Mutex
	var taskIDs []int64

	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp, err := doAuthRequestRaw(
				server.URL, cookie, http.MethodPost, "/tasks",
				fmt.Sprintf("concurrent-v3-%d-%d", time.Now().UnixNano(), i),
				createTaskBody("prime-count", "1000"), "",
			)
			if err != nil {
				t.Errorf("request failed: %v", err)
				return
			}

			switch resp.Status {
			case http.StatusCreated:
				created.Add(1)
				var createdTask task.Task
				if err := json.Unmarshal([]byte(resp.Body), &createdTask); err == nil {
					mu.Lock()
					taskIDs = append(taskIDs, createdTask.ID)
					mu.Unlock()
				}
			case http.StatusTooManyRequests:
				limited.Add(1)
			default:
				t.Errorf("unexpected status %d: %s", resp.Status, resp.Body)
			}
		}(i)
	}
	wg.Wait()

	for _, id := range taskIDs {
		cleanupTaskByID(t, env, id)
	}

	if created.Load() != 5 {
		t.Fatalf("created=%d, want exactly 5", created.Load())
	}
	if limited.Load() != requests-5 {
		t.Fatalf("limited=%d, want %d", limited.Load(), requests-5)
	}
}

func TestV3SessionLogoutExpiryAndOrigin(t *testing.T) {
	env := newTestEnv(t)
	server := newAuthTestServer(t, env, nil)
	cookie := server.cookie(t, env.userID)

	me := doAuthRequest(
		t, server.URL, cookie, http.MethodGet, "/auth/me", "", "", "",
	)
	if me.Status != http.StatusOK {
		t.Fatalf("me: %d %s", me.Status, me.Body)
	}

	// Disallowed browser Origin is rejected before the handler.
	blocked := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/tasks",
		uniqueKey(t), createTaskBody("prime-count", "1000"),
		"https://evil.example",
	)
	if blocked.Status != http.StatusForbidden {
		t.Fatalf("evil origin: %d %s", blocked.Status, blocked.Body)
	}

	// Logout invalidates the server-side session.
	logout := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/auth/logout", "", "", "",
	)
	if logout.Status != http.StatusNoContent {
		t.Fatalf("logout: %d %s", logout.Status, logout.Body)
	}
	afterLogout := doAuthRequest(
		t, server.URL, cookie, http.MethodGet, "/tasks", "", "", "",
	)
	if afterLogout.Status != http.StatusUnauthorized {
		t.Fatalf("after logout: %d %s", afterLogout.Status, afterLogout.Body)
	}

	// Session TTL expiry (RedisSessions uses a 1h TTL in the test server).
	expiring := server.cookie(t, env.userID)
	server.Redis.FastForward(2 * time.Hour)
	expired := doAuthRequest(
		t, server.URL, expiring, http.MethodGet, "/tasks", "", "", "",
	)
	if expired.Status != http.StatusUnauthorized {
		t.Fatalf("expired session: %d %s", expired.Status, expired.Body)
	}
}

type unavailableLimiter struct{}

func (unavailableLimiter) Allow(
	context.Context, string, int, time.Duration,
) (auth.Decision, error) {
	return auth.Decision{}, auth.ErrUnavailable
}

func TestV3DeepResearchFailsClosedWhenLimiterUnavailable(t *testing.T) {
	env := newTestEnv(t)
	server := newAuthTestServer(t, env, func(cfg *httpapi.AuthConfig) {
		cfg.Limiter = unavailableLimiter{}
	})
	cookie := server.cookie(t, env.userID)

	deep := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/tasks",
		uniqueKey(t),
		createTaskBody("deep-research", `{"query":"x","report_type":"research_report"}`),
		"",
	)
	if deep.Status != http.StatusServiceUnavailable {
		t.Fatalf("deep research with limiter down: %d %s", deep.Status, deep.Body)
	}

	// Ordinary tasks are not denied by a limiter outage.
	normal := doAuthRequest(
		t, server.URL, cookie, http.MethodPost, "/tasks",
		uniqueKey(t), createTaskBody("prime-count", "1000"), "",
	)
	if normal.Status != http.StatusCreated {
		t.Fatalf("ordinary task with limiter down: %d %s", normal.Status, normal.Body)
	}
	var normalTask task.Task
	if err := json.Unmarshal([]byte(normal.Body), &normalTask); err != nil {
		t.Fatal(err)
	}
	cleanupTaskByID(t, env, normalTask.ID)
}

func TestV3AuthLoginRateLimit(t *testing.T) {
	env := newTestEnv(t)
	server := newAuthTestServer(t, env, func(cfg *httpapi.AuthConfig) {
		cfg.AuthIPRateLimitPerMinute = 2
	})

	email := fmt.Sprintf("v3-login-%d@example.com", time.Now().UnixNano())
	body := fmt.Sprintf(`{"email":%q,"password":"wrong-password"}`, email)

	for i := 0; i < 2; i++ {
		resp := doAuthRequest(
			t, server.URL, "", http.MethodPost, "/auth/login", "", body, "",
		)
		if resp.Status != http.StatusUnauthorized {
			t.Fatalf("login attempt %d: %d %s", i+1, resp.Status, resp.Body)
		}
	}

	limited := doAuthRequest(
		t, server.URL, "", http.MethodPost, "/auth/login", "", body, "",
	)
	if limited.Status != http.StatusTooManyRequests {
		t.Fatalf("third login: %d %s", limited.Status, limited.Body)
	}
	if limited.Header.Get("Retry-After") == "" {
		t.Fatal("auth 429 missing Retry-After")
	}
}
