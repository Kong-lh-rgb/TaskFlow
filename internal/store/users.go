package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/go-sql-driver/mysql"

	"taskflow/internal/auth"
)

// CreateUser inserts a new account. Duplicate emails map to ErrEmailTaken.
func (s *Store) CreateUser(
	ctx context.Context,
	email string,
	passwordHash string,
) (auth.User, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	result, err := s.db.ExecContext(queryCtx, `
		INSERT INTO users (email, password_hash)
		VALUES (?, ?)
	`, email, passwordHash)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			return auth.User{}, auth.ErrEmailTaken
		}
		return auth.User{}, err
	}

	id, err := result.LastInsertId()
	if err != nil {
		return auth.User{}, err
	}

	return s.GetUserByID(queryCtx, id)
}

// GetUserByEmail looks up an account by normalized email.
func (s *Store) GetUserByEmail(
	ctx context.Context,
	email string,
) (auth.User, error) {
	return s.getUser(ctx, `
		SELECT id, email, password_hash, created_at
		FROM users
		WHERE email = ?
	`, email)
}

// GetUserByID looks up an account by primary key.
func (s *Store) GetUserByID(
	ctx context.Context,
	id int64,
) (auth.User, error) {
	return s.getUser(ctx, `
		SELECT id, email, password_hash, created_at
		FROM users
		WHERE id = ?
	`, id)
}

func (s *Store) getUser(
	ctx context.Context,
	query string,
	arg any,
) (auth.User, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	var user auth.User
	err := s.db.QueryRowContext(queryCtx, query, arg).Scan(
		&user.ID,
		&user.Email,
		&user.PasswordHash,
		&user.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return auth.User{}, auth.ErrUserNotFound
	}
	if err != nil {
		return auth.User{}, err
	}

	return user, nil
}
