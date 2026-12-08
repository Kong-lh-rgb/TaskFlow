package task

import (
	"context"
	"fmt"
	"strconv"
)

// executeTask 负责执行实际业务。
func executeTask(
	ctx context.Context,
	name string,
	description string,
) (string, error) {
	switch name {
	case "prime-count":
		limit, err := strconv.Atoi(description)
		if err != nil || limit < 2 || limit > 5000000 {
			return "", fmt.Errorf(
				"limit must be between 2 and 5000000",
			)
		}

		count := 0

		for n := 2; n <= limit; n++ {
			// 定期检查任务是否被取消
			if n%1000 == 0 {
				if err := ctx.Err(); err != nil {
					return "", err
				}
			}

			if isPrime(n) {
				count++
			}
		}

		return strconv.Itoa(count), nil

	default:
		return "", fmt.Errorf("unknown task type: %s", name)
	}
}

func isPrime(n int) bool {
	if n < 2 {
		return false
	}

	for i := 2; i <= n/i; i++ {
		if n%i == 0 {
			return false
		}
	}

	return true
}
