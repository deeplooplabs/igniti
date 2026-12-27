package wire_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/builtin/wire"
)

// 编译期断言：wire.Cleanup 满足核心 Closer（符合预期，放在有核心依赖的测试里或改用结构断言均可）。
var _ igniti.Closer = (*wire.Cleanup)(nil)

func TestCleanup_OnceAcrossDeferAndCloser(t *testing.T) {
	var n atomic.Int32
	c := wire.NewCleanup(func() { n.Add(1) })

	// 模拟同时被 defer 与 WithClosers 调用，外加并发调用
	defer func() {
		_ = c.Close(context.Background())
		if got := n.Load(); got != 1 {
			t.Fatalf("cleanup 被调用了 %d 次，want 1", got)
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _ = c.Close(context.Background()) }()
	}
	wg.Wait()
}
