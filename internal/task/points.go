package task

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// PointExecutor 是 add-points 业务执行器依赖的接口。
// 实现必须保证同一个 taskID 的业务效果只生效一次。
type PointExecutor interface {
	ApplyTaskPoints(
		ctx context.Context,
		taskID int64,
		accountID int64,
		amount int64,
	) (balance int64, applied bool, err error)
}

// executeClaimed 执行业务任务。
// prime-count 保持纯计算；add-points 通过 PointExecutor 在数据库
// 事务中完成“操作记录 + 积分增加”。
func (s *Service) executeClaimed(
	ctx context.Context,
	t *Task,
) (string, error) {

	switch t.Name {
	case "deep-research":
		if s.remoteResearch != nil {
			return s.remoteResearch.Execute(ctx, t)
		}
		return s.executeDeepResearch(ctx, t)

	case "add-points":
		return s.executeAddPoints(ctx, t)

	default:
		// prime-count / sleep 保持原有执行语义。
		return executeTask(ctx, t.Name, t.Description)
	}
}

func (s *Service) executeAddPoints(
	ctx context.Context,
	t *Task,
) (string, error) {
	if s.points == nil {
		return "", fmt.Errorf("add-points executor is not configured")
	}

	accountID, amount, err := parseAddPointsDescription(t.Description)
	if err != nil {
		return "", err
	}

	balance, applied, err := s.points.ApplyTaskPoints(
		ctx, t.ID, accountID, amount,
	)
	if err != nil {
		return "", fmt.Errorf(
			"apply points for task %d: %w", t.ID, err,
		)
	}

	// applied=false 表示这是同一 task_id 的重复执行，
	// 积分已经在之前提交过；结果记录当前余额，方便排查。
	return fmt.Sprintf("points=%d applied=%t", balance, applied), nil
}

// parseAddPointsDescription 解析 "accountID:amount"。
func parseAddPointsDescription(
	description string,
) (accountID int64, amount int64, err error) {

	parts := strings.Split(strings.TrimSpace(description), ":")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf(
			"add-points description must be accountID:amount",
		)
	}

	accountID, err = strconv.ParseInt(
		strings.TrimSpace(parts[0]), 10, 64,
	)
	if err != nil || accountID <= 0 {
		return 0, 0, fmt.Errorf("invalid account id")
	}

	amount, err = strconv.ParseInt(
		strings.TrimSpace(parts[1]), 10, 64,
	)
	if err != nil || amount <= 0 {
		return 0, 0, fmt.Errorf("amount must be a positive integer")
	}

	return accountID, amount, nil
}
