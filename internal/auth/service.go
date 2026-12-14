package auth

import (
	"context"
	"errors"
	"net/mail"
	"strings"
	"time"
)

const (
	// MinPasswordLength is the minimum accepted registration password.
	MinPasswordLength = 8
	// MaxPasswordLength bounds the expensive Argon2id input.
	MaxPasswordLength = 128
	// MaxEmailLength is the RFC 5321 practical limit.
	MaxEmailLength = 254
)

var (
	// ErrEmailTaken is returned when registration hits the unique email index.
	ErrEmailTaken = errors.New("email is already registered")
	// ErrUserNotFound means no user with that id/email exists.
	ErrUserNotFound = errors.New("user not found")
	// ErrInvalidCredentials deliberately does not say whether the email exists.
	ErrInvalidCredentials = errors.New("invalid email or password")
	// ErrInvalidEmail means the address failed normalization/validation.
	ErrInvalidEmail = errors.New("invalid email address")
	// ErrWeakPassword means the password failed the length policy.
	ErrWeakPassword = errors.New("password must be between 8 and 128 characters")
)

// User is the authenticated account view. PasswordHash is never serialized.
type User struct {
	ID           int64     `json:"id"`
	Email        string    `json:"email"`
	PasswordHash string    `json:"-"`
	CreatedAt    time.Time `json:"created_at"`
}

// UserRepository is implemented by internal/store.
type UserRepository interface {
	CreateUser(ctx context.Context, email, passwordHash string) (User, error)
	GetUserByEmail(ctx context.Context, email string) (User, error)
	GetUserByID(ctx context.Context, id int64) (User, error)
}

// SessionStore keeps opaque session ids. Implementations may be Redis-backed.
type SessionStore interface {
	Create(ctx context.Context, userID int64) (string, error)
	Get(ctx context.Context, sessionID string) (int64, error)
	Delete(ctx context.Context, sessionID string) error
}

// Service owns registration, login and session validation.
type Service struct {
	users    UserRepository
	sessions SessionStore
	ttl      time.Duration

	// dummyHash equalizes the cost of a login for an unknown email.
	dummyHash string
}

// NewService wires the user repository and session store.
func NewService(
	users UserRepository,
	sessions SessionStore,
	ttl time.Duration,
) *Service {
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}

	dummyHash, _ := HashPassword("taskflow-dummy-password")
	return &Service{
		users:     users,
		sessions:  sessions,
		ttl:       ttl,
		dummyHash: dummyHash,
	}
}

// NormalizeEmail trims and lowercases an address for storage and lookup.
func NormalizeEmail(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}

// ValidateEmail enforces a bare address (no display name) and the length cap.
func ValidateEmail(email string) bool {
	if email == "" || len(email) > MaxEmailLength {
		return false
	}

	parsed, err := mail.ParseAddress(email)
	if err != nil || parsed.Address != email || parsed.Name != "" {
		return false
	}

	// ParseAddress accepts a few shapes without a dot; require host.tld.
	at := strings.LastIndexByte(email, '@')
	return at > 0 && at < len(email)-3 &&
		strings.Contains(email[at+1:], ".") &&
		!strings.HasPrefix(email[at+1:], ".") &&
		!strings.HasSuffix(email[at+1:], ".")
}

// ValidatePassword checks the length policy. Passwords are not trimmed.
func ValidatePassword(password string) bool {
	return len(password) >= MinPasswordLength &&
		len(password) <= MaxPasswordLength
}

// Register creates an account and immediately opens a session.
func (s *Service) Register(
	ctx context.Context,
	email, password string,
) (User, string, error) {
	email = NormalizeEmail(email)
	if !ValidateEmail(email) {
		return User{}, "", ErrInvalidEmail
	}
	if !ValidatePassword(password) {
		return User{}, "", ErrWeakPassword
	}

	hash, err := HashPassword(password)
	if err != nil {
		return User{}, "", err
	}

	user, err := s.users.CreateUser(ctx, email, hash)
	if err != nil {
		return User{}, "", err
	}

	sessionID, err := s.sessions.Create(ctx, user.ID)
	if err != nil {
		return User{}, "", err
	}

	return user, sessionID, nil
}

// Login verifies credentials and opens a new session.
// Unknown emails and wrong passwords return the same error.
func (s *Service) Login(
	ctx context.Context,
	email, password string,
) (User, string, error) {
	email = NormalizeEmail(email)

	user, err := s.users.GetUserByEmail(ctx, email)
	if errors.Is(err, ErrUserNotFound) {
		// Burn comparable time so response timing does not reveal the email.
		VerifyPassword(s.dummyHash, password)
		return User{}, "", ErrInvalidCredentials
	}
	if err != nil {
		return User{}, "", err
	}

	if !VerifyPassword(user.PasswordHash, password) {
		return User{}, "", ErrInvalidCredentials
	}

	sessionID, err := s.sessions.Create(ctx, user.ID)
	if err != nil {
		return User{}, "", err
	}

	return user, sessionID, nil
}

// Authenticate resolves a session id to the current user.
// A deleted user also invalidates the session.
func (s *Service) Authenticate(
	ctx context.Context,
	sessionID string,
) (User, error) {
	userID, err := s.sessions.Get(ctx, sessionID)
	if err != nil {
		return User{}, err
	}

	user, err := s.users.GetUserByID(ctx, userID)
	if errors.Is(err, ErrUserNotFound) {
		_ = s.sessions.Delete(ctx, sessionID)
		return User{}, ErrSessionNotFound
	}
	if err != nil {
		return User{}, err
	}

	return user, nil
}

// Logout removes the server-side session. It is idempotent.
func (s *Service) Logout(ctx context.Context, sessionID string) error {
	if sessionID == "" {
		return nil
	}
	return s.sessions.Delete(ctx, sessionID)
}

// SessionTTL is the configured lifetime for newly created sessions.
func (s *Service) SessionTTL() time.Duration {
	return s.ttl
}
