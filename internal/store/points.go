package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// ErrPointOperationConflict 表示同一个 task_id 已被用于不同的
// 账户/金额。它不能被当成“已执行过”静默吞掉，否则会把
// 参数不一致的重复请求误判为幂等命中。
var ErrPointOperationConflict = errors.New(
	"point operation conflict for the same task id",
)

const pointOperationTimeout = 5 * time.Second

// EnsurePointSchema 幂等创建业务幂等示例所需的表。
// 生产环境应由迁移脚本执行；这里供集成测试和本地演示自举。
func (s *Store) EnsurePointSchema(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS point_accounts (
			id BIGINT NOT NULL,
			points BIGINT NOT NULL DEFAULT 0,
			updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
				ON UPDATE CURRENT_TIMESTAMP(6),
			PRIMARY KEY (id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
	`)
	if err != nil {
		return err
	}

	_, err = s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS point_operations (
			task_id BIGINT NOT NULL,
			account_id BIGINT NOT NULL,
			amount BIGINT NOT NULL,
			created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			PRIMARY KEY (task_id),
			KEY idx_point_operations_account (account_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
	`)
	return err
}

// ApplyTaskPoints 以 task_id 作为业务操作 ID，幂等地给账户加积分。
//
// 返回 applied=true 表示本次真正加了一次；applied=false 表示
// 该 task_id 的业务操作已在之前提交过，本次只是确认结果。
//
// 积分变更与 point_operations 记录在同一个事务内提交：
// 只有操作记录插入成功，积分才会增加；两者要么都生效，要么都回滚。
func (s *Store) ApplyTaskPoints(
	ctx context.Context,
	taskID int64,
	accountID int64,
	amount int64,
) (balance int64, applied bool, err error) {

	if taskID <= 0 || accountID <= 0 || amount <= 0 {
		return 0, false, fmt.Errorf(
			"taskID, accountID and amount must be positive",
		)
	}

	opCtx, cancel := context.WithTimeout(ctx, pointOperationTimeout)
	defer cancel()

	tx, err := s.db.BeginTx(opCtx, nil)
	if err != nil {
		return 0, false, wrapRetryable(err)
	}
	defer tx.Rollback()

	// 先插业务操作 ID。唯一键冲突意味着同一业务操作已经提交过。
	_, err = tx.ExecContext(opCtx, `
		INSERT INTO point_operations (task_id, account_id, amount)
		VALUES (?, ?, ?)
	`, taskID, accountID, amount)

	if err != nil {
		if !isDuplicatePointOperation(err) {
			return 0, false, wrapRetryable(err)
		}

		// 回滚当前事务后读取已提交的操作，确认真的是同一操作。
		// 不能在这里把任何 1062 都当成功：只有 task_id 的
		// 唯一键冲突才是幂等命中。
		if rbErr := tx.Rollback(); rbErr != nil &&
			!errors.Is(rbErr, sql.ErrTxDone) {
			return 0, false, rbErr
		}

		return s.resolveAppliedPointOperation(
			opCtx, taskID, accountID, amount,
		)
	}

	result, err := tx.ExecContext(opCtx, `
		UPDATE point_accounts
		SET points = points + ?
		WHERE id = ?
	`, amount, accountID)
	if err != nil {
		return 0, false, wrapRetryable(err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if affected == 0 {
		// 账户不存在：回滚操作记录，避免留下“已执行但未加积分”
		return 0, false, fmt.Errorf(
			"point account %d not found", accountID,
		)
	}

	if err := tx.QueryRowContext(opCtx, `
		SELECT points FROM point_accounts WHERE id = ?
	`, accountID).Scan(&balance); err != nil {
		return 0, false, err
	}

	if err := tx.Commit(); err != nil {
		return 0, false, wrapRetryable(err)
	}

	return balance, true, nil
}

// resolveAppliedPointOperation 在唯一键冲突并回滚后确认：
// 已有操作与本次请求的账户/金额一致，则返回当前余额且 applied=false。
func (s *Store) resolveAppliedPointOperation(
	ctx context.Context,
	taskID int64,
	accountID int64,
	amount int64,
) (int64, bool, error) {

	var storedAccountID int64
	var storedAmount int64

	err := s.db.QueryRowContext(ctx, `
		SELECT account_id, amount
		FROM point_operations
		WHERE task_id = ?
	`, taskID).Scan(&storedAccountID, &storedAmount)

	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, fmt.Errorf(
			"point operation %d not found after duplicate key error",
			taskID,
		)
	}
	if err != nil {
		return 0, false, wrapRetryable(err)
	}

	if storedAccountID != accountID || storedAmount != amount {
		return 0, false, fmt.Errorf(
			"%w: task=%d stored=(account=%d,amount=%d) requested=(account=%d,amount=%d)",
			ErrPointOperationConflict,
			taskID, storedAccountID, storedAmount, accountID, amount,
		)
	}

	var balance int64
	if err := s.db.QueryRowContext(ctx, `
		SELECT points FROM point_accounts WHERE id = ?
	`, accountID).Scan(&balance); err != nil {
		return 0, false, err
	}

	return balance, false, nil
}

// isDuplicatePointOperation 精确识别 point_operations 的唯一键冲突。
// task_id 是主键，错误信息通常是
// "Duplicate entry '...' for key 'point_operations.PRIMARY'"。
func isDuplicatePointOperation(err error) bool {
	var mysqlErr *mysql.MySQLError

	if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1062 {
		return false
	}

	msg := strings.ToLower(mysqlErr.Message)
	return strings.Contains(msg, "point_operations")
}
