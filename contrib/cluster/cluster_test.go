package cluster_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
	"github.com/deeplooplabs/igniti/contrib/cluster"
)

type unitShape interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

var _ unitShape = (*cluster.Singleton)(nil)

// faultElector 包装 Elector，可按指令让续约失败以模拟"租约丢失"（如网络分区）。
type faultElector struct {
	inner    cluster.Elector
	failFlag atomic.Bool
}

func (f *faultElector) Acquire(ctx context.Context, name string, ttl time.Duration) (cluster.Lease, error) {
	l, err := f.inner.Acquire(ctx, name, ttl)
	if err != nil {
		return nil, err
	}
	return &faultLease{inner: l, flag: &f.failFlag}, nil
}

type faultLease struct {
	inner cluster.Lease
	flag  *atomic.Bool
}

func (l *faultLease) Renew(ctx context.Context) error {
	if l.flag.Load() {
		return cluster.ErrLeaseLost
	}
	return l.inner.Renew(ctx)
}

func (l *faultLease) Release(ctx context.Context) error { return l.inner.Release(ctx) }

func quietLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestSingleton_LeaseLossCancelsTermJoinsBeforeAnyNextTerm(t *testing.T) {
	elector, err := cluster.NewMemoryElector()
	if err != nil {
		t.Fatal(err)
	}
	fa := &faultElector{inner: elector}
	fb := &faultElector{inner: elector}

	var (
		mu        sync.Mutex
		orderLog  []string
		active    int
		maxActive int
	)

	enter := func(label string) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		orderLog = append(orderLog, label+":start")
		mu.Unlock()
	}
	exit := func(label string) {
		mu.Lock()
		orderLog = append(orderLog, label+":exit")
		active--
		mu.Unlock()
	}

	startA := make(chan struct{}, 4)
	sA, err := cluster.NewSingleton("leader-lock", fa, func(ctx context.Context) error {
		enter("A")
		startA <- struct{}{}
		<-ctx.Done()
		time.Sleep(30 * time.Millisecond) // 模拟在途收尾工作：这期间任何新任期都绝不能开始
		exit("A")
		return nil
	}, cluster.WithLeaseTTL(500*time.Millisecond), cluster.WithRenewInterval(40*time.Millisecond), cluster.WithLogger(quietLog()))
	if err != nil {
		t.Fatal(err)
	}

	startB := make(chan struct{}, 4)
	sB, err := cluster.NewSingleton("leader-lock", fb, func(ctx context.Context) error {
		enter("B")
		startB <- struct{}{}
		<-ctx.Done()
		exit("B")
		return nil
	}, cluster.WithLeaseTTL(500*time.Millisecond), cluster.WithRenewInterval(40*time.Millisecond), cluster.WithLogger(quietLog()))
	if err != nil {
		t.Fatal(err)
	}

	runA := make(chan error, 1)
	runB := make(chan error, 1)
	go func() { runA <- sA.Run(context.Background()) }()

	<-startA // A 已当选并开始运行

	// B 同时竞选：在 A 持租约且正常续约期间，B 绝不能开始执行
	go func() { runB <- sB.Run(context.Background()) }()
	select {
	case <-startB:
		t.Fatal("B 在 A 正常持租约期间提前开始执行")
	case <-time.After(100 * time.Millisecond):
	}

	// A 的租约续约开始失败（模拟失联）→ A 的任期 ctx 必须被取消、A 完全退出后，才允许 B 或新一轮 A 开始
	fa.failFlag.Store(true)
	select {
	case <-startB:
	case <-startA:
	case <-time.After(3 * time.Second):
		t.Fatal("A 租约丢失后没有任何新任期开始（应释放租约并重新竞选）")
	}

	if got := maxActive; got != 1 {
		t.Fatalf("观测到同时并行的任期数 maxActive=%d，发生脑裂双跑！", got)
	}

	mu.Lock()
	logs := strings.Join(orderLog, " -> ")
	mu.Unlock()
	t.Logf("任期交错顺序：%s", logs)

	// 优雅收尾
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := sA.Shutdown(ctx); err != nil {
		t.Errorf("sA.Shutdown() = %v", err)
	}
	if err := sB.Shutdown(ctx); err != nil {
		t.Errorf("sB.Shutdown() = %v", err)
	}
	<-runA
	<-runB

	mu.Lock()
	defer mu.Unlock()
	if active != 0 {
		t.Fatalf("结束后 active = %d, want 0", active)
	}
}

func TestSingleton_TermCompletionErrorAndPanic(t *testing.T) {
	// 自然完成：返回 nil 且释放租约（另一个竞选者随后能拿到）
	elector, err := cluster.NewMemoryElector()
	if err != nil {
		t.Fatal(err)
	}
	s1, err := cluster.NewSingleton("job", elector, func(ctx context.Context) error { return nil }, cluster.WithLogger(quietLog()))
	if err != nil {
		t.Fatal(err)
	}
	if err := s1.Run(context.Background()); err != nil {
		t.Fatalf("自然完成 Run() = %v", err)
	}
	acquired, err := elector.Acquire(context.Background(), "job", time.Second)
	if err != nil {
		t.Fatalf("任期结束后租约未释放：%v", err)
	}
	_ = acquired.Release(context.Background())

	// 错误传播 + 释放租约
	boom := errors.New("task failed")
	s2, err := cluster.NewSingleton("job2", elector, func(ctx context.Context) error { return boom }, cluster.WithLogger(quietLog()))
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.Run(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("Run() = %v, want wrapped boom", err)
	}

	// panic 恢复为错误而不是打挂整个进程
	s3, err := cluster.NewSingleton("job3", elector, func(ctx context.Context) error { panic("nil deref") }, cluster.WithLogger(quietLog()))
	if err != nil {
		t.Fatal(err)
	}
	err = s3.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "cluster: term panicked") {
		t.Fatalf("panic 应转为错误返回，得到：%v", err)
	}
}

func TestSingleton_ShutdownBudgetAndJoinSemantics(t *testing.T) {
	// 卡死不响应取消的任期：Shutdown 按预算报错，但 Run 仍等任期真正退出后才返回
	elector, err := cluster.NewMemoryElector()
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	s, err := cluster.NewSingleton("stuck", elector, func(ctx context.Context) error {
		close(started)
		<-release
		return nil
	}, cluster.WithLeaseTTL(2*time.Second), cluster.WithRenewInterval(200*time.Millisecond), cluster.WithLogger(quietLog()))
	if err != nil {
		t.Fatal(err)
	}

	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(context.Background()) }()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err = s.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("卡死任期下 Shutdown() = %v, want DeadlineExceeded", err)
	}
	// Run 仍阻塞（在等任期退出），尚未返回
	select {
	case <-runDone:
		t.Fatal("任期未退出时 Run 不应返回")
	default:
	}
	close(release)
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("任期退出后 Run() = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("释放任期后 Run 仍未返回")
	}
	// 现在再 Shutdown 立即成功
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatalf("结束后 Shutdown() = %v", err)
	}
}

func TestSingleton_ShutdownBeforeRunIsNoop(t *testing.T) {
	elector, err := cluster.NewMemoryElector()
	if err != nil {
		t.Fatal(err)
	}
	s, err := cluster.NewSingleton("x", elector, func(ctx context.Context) error {
		t.Error("Shutdown 在 Run 之前调用时不应执行任期")
		return nil
	}, cluster.WithLogger(quietLog()))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	if err := s.Run(context.Background()); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

func TestMemoryElector_TTLExpiryAndFencing(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fc := clock.NewFake(base)
	e, err := cluster.NewMemoryElector(cluster.WithElectClock(fc), cluster.WithRetryInterval(time.Hour)) // 大 retry 确保只靠前序唤醒而非轮询
	if err != nil {
		t.Fatal(err)
	}

	l1, err := e.Acquire(context.Background(), "job", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// 推进 11s 超过 TTL 且不续约 → 新竞选者立即拿到（不需要 Advance 重试间隔）
	fc.Advance(11 * time.Second)
	l2, err := e.Acquire(context.Background(), "job", 10*time.Second)
	if err != nil {
		t.Fatalf("TTL 过期后应可竞选成功：%v", err)
	}

	// 旧持有者被 fence：Renew 返回 ErrLeaseLost
	if err := l1.Renew(context.Background()); !errors.Is(err, cluster.ErrLeaseLost) {
		t.Fatalf("过期旧持有者 Renew() = %v, want ErrLeaseLost", err)
	}
	// 旧持有者迟到释放不能误删新持有者的租约
	if err := l1.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := e.Acquire(cctx, "job", time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("旧持有者 Release 后租约仍应被 l2 持有，但 Acquire 返回 %v", err)
	}

	// l2 正常 Release 后立刻可重新获得
	_ = l2.Release(context.Background())
	l3, err := e.Acquire(context.Background(), "job", time.Second)
	if err != nil || l3 == nil {
		t.Fatalf("l2 释放后应能获取：%v", err)
	}
}
