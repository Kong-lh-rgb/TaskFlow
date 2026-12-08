// Package store 是数据访问层：
// 封装 MySQL 事务、SQL 与行到领域对象的映射。
package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// ErrNotFound 表示记录不存在。
var ErrNotFound = errors.New("not found")

// Store 封装 MySQL 连接池。
type Store struct {
	db *sql.DB
}

// Open 建立连接池并验证数据库可用。
func Open(dsn string) (*Store, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}

	return &Store{db: db}, nil
}

// Close 关闭连接池。
func (s *Store) Close() error {
	return s.db.Close()
}
