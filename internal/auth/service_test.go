package auth

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"
)

type fakeUsers struct {
	mu      sync.Mutex
	nextID  int64
	byEmail map[string]User
	byID    map[int64]User
}

func newFakeUsers() *fakeUsers {
	return &fakeUsers{
		nextID:  0,
		byEmail: make(map[string]User),
		byID:    make(map[int64]User),
	}
}

func (f *fakeUsers) CreateUser(
	_ context.Context,
	email string,
	hash string,
) (User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if _, ok := f.byEmail[email]; ok {
		return User{}, ErrEmailTaken
	}

	f.nextID++
	user := User{
		ID:           f.nextID,
		Email:        email,
		PasswordHash: hash,
		CreatedAt:    time.Now().UTC(),
	}
	f.byEmail[email] = user
	f.byID[user.ID] = user
	return user, nil
}

func (f *fakeUsers) GetUserByEmail(
	_ context.Context,
	email string,
) (User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	user, ok := f.byEmail[email]
	if !ok {
		return User{}, ErrUserNotFound
	}
	return user, nil
}

func (f *fakeUsers) GetUserByID(
	_ context.Context,
	id int64,
) (User, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	user, ok := f.byID[id]
	if !ok {
		return User{}, ErrUserNotFound
	}
	return user, nil
}

type fakeSessions struct {
	mu     sync.Mutex
	next   int
	values map[string]int64
}

func newFakeSessions() *fakeSessions {
	return &fakeSessions{values: make(map[string]int64)}
}

func (f *fakeSessions) Create(_ context.Context, userID int64) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.next++
	sessionID := "session-" + strconv.Itoa(f.next)
	f.values[sessionID] = userID
	return sessionID, nil
}

func (f *fakeSessions) Get(_ context.Context, sessionID string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	userID, ok := f.values[sessionID]
	if !ok {
		return 0, ErrSessionNotFound
	}
	return userID, nil
}

func (f *fakeSessions) Delete(_ context.Context, sessionID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.values, sessionID)
	return nil
}

func newTestService() (*Service, *fakeUsers, *fakeSessions) {
	users := newFakeUsers()
	sessions := newFakeSessions()
	return NewService(users, sessions, time.Hour), users, sessions
}

func TestRegisterLoginLogout(t *testing.T) {
	svc, _, _ := newTestService()
	ctx := context.Background()

	user, sessionID, err := svc.Register(
		ctx, "  Owner@Example.com ", "long-enough-password",
	)
	if err != nil {
		t.Fatal(err)
	}
	if user.Email != "owner@example.com" || sessionID == "" {
		t.Fatalf("unexpected register result: %+v session=%q", user, sessionID)
	}

	current, err := svc.Authenticate(ctx, sessionID)
	if err != nil || current.ID != user.ID {
		t.Fatalf("authenticate: user=%+v err=%v", current, err)
	}

	if err := svc.Logout(ctx, sessionID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Authenticate(ctx, sessionID); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound, got %v", err)
	}

	_, newSession, err := svc.Login(
		ctx, "owner@example.com", "long-enough-password",
	)
	if err != nil || newSession == "" {
		t.Fatalf("login: session=%q err=%v", newSession, err)
	}
}

func TestRegisterRejectsDuplicatesAndBadInput(t *testing.T) {
	svc, _, _ := newTestService()
	ctx := context.Background()

	if _, _, err := svc.Register(ctx, "a@b.co", "12345678"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.Register(ctx, "A@B.CO", "12345678"); !errors.Is(err, ErrEmailTaken) {
		t.Fatalf("expected ErrEmailTaken, got %v", err)
	}
	if _, _, err := svc.Register(ctx, "not-an-email", "12345678"); !errors.Is(err, ErrInvalidEmail) {
		t.Fatalf("expected ErrInvalidEmail, got %v", err)
	}
	if _, _, err := svc.Register(ctx, "c@d.co", "short"); !errors.Is(err, ErrWeakPassword) {
		t.Fatalf("expected ErrWeakPassword, got %v", err)
	}
}

func TestLoginUsesGenericErrorForUnknownEmail(t *testing.T) {
	svc, _, _ := newTestService()
	ctx := context.Background()

	if _, _, err := svc.Register(ctx, "a@b.co", "12345678"); err != nil {
		t.Fatal(err)
	}

	_, _, wrongPassword := svc.Login(ctx, "a@b.co", "wrong-password")
	_, _, unknownEmail := svc.Login(ctx, "missing@b.co", "wrong-password")

	if !errors.Is(wrongPassword, ErrInvalidCredentials) ||
		!errors.Is(unknownEmail, ErrInvalidCredentials) {
		t.Fatalf(
			"expected identical ErrInvalidCredentials, got %v and %v",
			wrongPassword, unknownEmail,
		)
	}
}

func TestAuthenticateDeletesSessionForMissingUser(t *testing.T) {
	svc, users, sessions := newTestService()
	ctx := context.Background()

	user, sessionID, err := svc.Register(ctx, "a@b.co", "12345678")
	if err != nil {
		t.Fatal(err)
	}

	users.mu.Lock()
	delete(users.byID, user.ID)
	delete(users.byEmail, user.Email)
	users.mu.Unlock()

	if _, err := svc.Authenticate(ctx, sessionID); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound, got %v", err)
	}
	if _, ok := sessions.values[sessionID]; ok {
		t.Fatal("orphaned session should be deleted")
	}
}
