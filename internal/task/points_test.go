package task

import (
	"context"
	"strings"
	"testing"
)

type fakePointExecutor struct {
	taskID    int64
	accountID int64
	amount    int64
	balance   int64
	applied   bool
	err       error
}

func (f *fakePointExecutor) ApplyTaskPoints(
	_ context.Context,
	taskID int64,
	accountID int64,
	amount int64,
) (int64, bool, error) {
	f.taskID = taskID
	f.accountID = accountID
	f.amount = amount
	return f.balance, f.applied, f.err
}

func TestParseAddPointsDescription(t *testing.T) {
	accountID, amount, err := parseAddPointsDescription("9001:50")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if accountID != 9001 || amount != 50 {
		t.Fatalf("got account=%d amount=%d", accountID, amount)
	}

	for _, invalid := range []string{"", "9001", "a:50", "9001:0", "9001:-5"} {
		if _, _, err := parseAddPointsDescription(invalid); err == nil {
			t.Fatalf("expected error for %q", invalid)
		}
	}
}

func TestExecuteClaimedAddPointsUsesTaskID(t *testing.T) {
	points := &fakePointExecutor{balance: 150, applied: true}
	svc := &Service{points: points}

	value, err := svc.executeClaimed(context.Background(), &Task{
		ID:          42,
		Name:        "add-points",
		Description: "9001:50",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if value != "points=150 applied=true" {
		t.Fatalf("unexpected result %q", value)
	}
	if points.taskID != 42 || points.accountID != 9001 || points.amount != 50 {
		t.Fatalf(
			"executor got task=%d account=%d amount=%d",
			points.taskID, points.accountID, points.amount,
		)
	}
}

func TestExecuteClaimedAddPointsRequiresExecutor(t *testing.T) {
	svc := &Service{}
	_, err := svc.executeClaimed(context.Background(), &Task{
		ID:          1,
		Name:        "add-points",
		Description: "9001:50",
	})
	if err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected not configured error, got %v", err)
	}
}

func TestExecuteClaimedKeepsPrimeCount(t *testing.T) {
	svc := &Service{}
	value, err := svc.executeClaimed(context.Background(), &Task{
		ID:          1,
		Name:        "prime-count",
		Description: "10",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if value != "4" {
		t.Fatalf("got %q, want 4", value)
	}
}
