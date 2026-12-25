package ignitetest

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestRunGuarded(t *testing.T) {
	sentinel := errors.New("expected failure")

	// 正常返回 nil
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runGuarded(ctx, func(ctx context.Context) error { <-ctx.Done(); return nil }); err != nil {
		t.Fatalf("正常返回 nil 时 runGuarded 应为 nil，实际 %v", err)
	}

	// 正常返回 error
	if err := runGuarded(context.Background(), func(ctx context.Context) error { return sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("runGuarded 应原样返回 error，实际 %v", err)
	}

	// panic 恢复成带堆栈的错误
	err := runGuarded(context.Background(), func(ctx context.Context) error { panic("kaboom") })
	if err == nil || !strings.Contains(err.Error(), "kaboom") || !strings.Contains(err.Error(), "goroutine") {
		t.Fatalf("panic 应转为带堆栈的错误，实际 %v", err)
	}
}
