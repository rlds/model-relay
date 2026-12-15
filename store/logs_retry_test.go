package store

import (
	"errors"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestRetryOnDeadlock(t *testing.T) {
	calls := 0
	err := retryOnDeadlock(func() error {
		calls++
		if calls < 3 {
			return &mysql.MySQLError{Number: 1213, Message: "Deadlock found"}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("deadlock 重试后应成功: %v", err)
	}
	if calls != 3 {
		t.Fatalf("重试次数 = %d，期望 3", calls)
	}

	nonRetry := errors.New("non-retryable")
	calls = 0
	err = retryOnDeadlock(func() error { calls++; return nonRetry })
	if !errors.Is(err, nonRetry) {
		t.Fatalf("非死锁错误应原样返回: %v", err)
	}
	if calls != 1 {
		t.Fatalf("非死锁错误不应重试，调用 %d 次", calls)
	}
}
