package registry

import (
	"context"
	"errors"
	"testing"
	"time"
)

// nextTimeout 是单次订阅 Next 的测试预算。
const nextTimeout = 2 * time.Second

// nextWithTimeout 以超时保护执行一次 Next（Next 阻塞语义的测试助手）。
func nextWithTimeout(t *testing.T, w Watcher, ctx context.Context) ([]Instance, error) {
	t.Helper()
	type result struct {
		insts []Instance
		err   error
	}
	ch := make(chan result, 1)
	go func() {
		insts, err := w.Next(ctx)
		ch <- result{insts, err}
	}()
	select {
	case r := <-ch:
		return r.insts, r.err
	case <-time.After(nextTimeout):
		t.Fatal("Next() did not return within timeout")
		return nil, nil
	}
}

// inst 构造一条 passing 的单端点实例（订阅测试的标准形态）。
func inst(id string) Instance {
	return Instance{
		ID:        id,
		Name:      "svc",
		Status:    StatusPassing,
		Endpoints: []Endpoint{{Protocol: "grpc", Addr: id}},
	}
}

// TestSubscribeFirstNextImmediate：缓存已填充时首个 Next 立即返回当前
// 快照（预发信号）。
func TestSubscribeFirstNextImmediate(t *testing.T) {
	fd := &fakeDiscovery{snap: []Instance{inst("a")}}
	r, err := NewResolver(fd, WithPollInterval(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	ctx := context.Background()
	if _, err := r.Get(ctx, "svc", Filter{}); err != nil {
		t.Fatalf("Get: %v", err)
	}
	w, err := r.Subscribe("svc", Filter{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = w.Close() }()
	insts, err := nextWithTimeout(t, w, ctx)
	if err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if len(insts) != 1 || insts[0].ID != "a" {
		t.Errorf("first Next = %v, want [a]", insts)
	}
}

// TestSubscribeReceivesUpdates：后端推送经缓存触发订阅通知；空快照
// （服务下线）同样推送。
func TestSubscribeReceivesUpdates(t *testing.T) {
	fd := &fakeDiscovery{snap: []Instance{inst("a")}}
	r, err := NewResolver(fd, WithPollInterval(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	ctx := context.Background()
	w, err := r.Subscribe("svc", Filter{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = w.Close() }()
	if _, err := nextWithTimeout(t, w, ctx); err != nil {
		t.Fatalf("first Next: %v", err)
	}
	fd.push([]Instance{inst("a"), inst("b")})
	insts, err := nextWithTimeout(t, w, ctx)
	if err != nil {
		t.Fatalf("second Next: %v", err)
	}
	if len(insts) != 2 {
		t.Errorf("Next after push = %d instances, want 2", len(insts))
	}
	fd.push(nil)
	insts, err = nextWithTimeout(t, w, ctx)
	if err != nil {
		t.Fatalf("Next after empty push: %v", err)
	}
	if len(insts) != 0 {
		t.Errorf("Next after empty push = %d instances, want 0 (offline)", len(insts))
	}
}

// TestSubscribeSignalCoalescing：连续两次变更只消费一次时，Next 拿到
// 最新快照（信号合并，不排队陈旧快照）。直驱 cacheEntry 消除 watchLoop
// 的异步时序（push → watchLoop 消费 → store 的传播由
// TestSubscribeReceivesUpdates 覆盖，此处仅测订阅机制本身的合并语义）。
// fakeDiscovery 用 silent 模式：Watch 不预推快照，缓存只由本测试直驱，
// 否则 watchLoop 的初始快照可能在两次 store 之后写入并覆盖最新快照。
func TestSubscribeSignalCoalescing(t *testing.T) {
	fd := &fakeDiscovery{snap: []Instance{inst("a")}, silent: true}
	r, err := NewResolver(fd, WithPollInterval(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	ctx := context.Background()
	e, ok := r.entryFor("svc")
	if !ok {
		t.Fatal("entryFor failed")
	}
	e.store([]Instance{inst("a")})
	w, err := r.Subscribe("svc", Filter{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = w.Close() }()
	if _, err := nextWithTimeout(t, w, ctx); err != nil {
		t.Fatalf("first Next: %v", err)
	}
	// 连续两次 store、其间不消费：两枚信号合并为一枚，Next 拿最新。
	e.store([]Instance{inst("a"), inst("b")})
	e.store([]Instance{inst("a"), inst("b"), inst("c")})
	insts, err := nextWithTimeout(t, w, ctx)
	if err != nil {
		t.Fatalf("Next after two stores: %v", err)
	}
	if len(insts) != 3 {
		t.Errorf("coalesced Next = %d instances, want 3 (latest only)", len(insts))
	}
}

// TestSubscribeAppliesFilter：订阅返回已按 Filter 过滤的快照——非 Passing
// 与非匹配协议在订阅边界被过滤。
func TestSubscribeAppliesFilter(t *testing.T) {
	fd := &fakeDiscovery{snap: []Instance{inst("a")}, silent: true}
	r, err := NewResolver(fd, WithPollInterval(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	ctx := context.Background()
	e, ok := r.entryFor("svc")
	if !ok {
		t.Fatal("entryFor failed")
	}

	p := inst("passing")
	httpOnly := Instance{
		ID: "http", Name: "svc", Status: StatusPassing,
		Endpoints: []Endpoint{{Protocol: "http", Addr: "h"}},
	}
	critical := inst("critical")
	critical.Status = StatusCritical
	e.store([]Instance{p, httpOnly, critical})

	w, err := r.Subscribe("svc", Filter{Protocol: "grpc"})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = w.Close() }()

	insts, err := nextWithTimeout(t, w, ctx)
	if err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if len(insts) != 1 || insts[0].ID != "passing" {
		t.Fatalf("first filtered Next = %+v, want only passing grpc", insts)
	}

	// 更新推送同样过滤。
	e.store([]Instance{p, httpOnly, critical, inst("b")})
	insts, err = nextWithTimeout(t, w, ctx)
	if err != nil {
		t.Fatalf("updated Next: %v", err)
	}
	if len(insts) != 2 {
		t.Fatalf("updated filtered Next = %+v, want 2", insts)
	}
}

// TestSubscribeClose：Close 幂等且之后 Next 返回 ErrClosed（Watcher 契约）；
// Close 后的变更不再产生通知。
func TestSubscribeClose(t *testing.T) {
	fd := &fakeDiscovery{snap: []Instance{inst("a")}}
	r, err := NewResolver(fd, WithPollInterval(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	ctx := context.Background()
	w, err := r.Subscribe("svc", Filter{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := nextWithTimeout(t, w, ctx); err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v (want idempotent)", err)
	}
	fd.push([]Instance{inst("b")})
	if _, err := nextWithTimeout(t, w, ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Next after Close = %v, want ErrClosed", err)
	}
}

// TestSubscribeAfterResolverClose：Resolver 关闭后 Next 返回
// ErrResolverClosed。
func TestSubscribeAfterResolverClose(t *testing.T) {
	fd := &fakeDiscovery{snap: []Instance{inst("a")}}
	r, err := NewResolver(fd, WithPollInterval(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	w, err := r.Subscribe("svc", Filter{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := nextWithTimeout(t, w, ctx); !errors.Is(err, ErrResolverClosed) {
		t.Fatalf("Next after Close = %v, want ErrResolverClosed", err)
	}
}

// TestSubscribeCallerCtxCancel：调用方 ctx 取消唤醒阻塞中的订阅 Next，
// 返回 ctx.Err()（与 Resolver 关闭的 ErrResolverClosed 区分）。
func TestSubscribeCallerCtxCancel(t *testing.T) {
	fd := &fakeDiscovery{snap: []Instance{inst("a")}, silent: true}
	r, err := NewResolver(fd, WithPollInterval(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	w, err := r.Subscribe("svc", Filter{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = w.Close() }()

	cctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	_, err = nextWithTimeout(t, w, cctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Next after caller cancel = %v, want context.Canceled", err)
	}
}

// TestSubscribePollingBackend：后端 Watch 不可用（DNS 式）时缓存由
// 轮询维护，订阅同样收到通知——订阅者对后端形态无感。
func TestSubscribePollingBackend(t *testing.T) {
	fd := &fakeDiscovery{snap: []Instance{inst("a")}, watchErr: errWatchBroken}
	r, err := NewResolver(fd, WithPollInterval(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	ctx := context.Background()
	w, err := r.Subscribe("svc", Filter{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = w.Close() }()
	if _, err := nextWithTimeout(t, w, ctx); err != nil {
		t.Fatalf("first Next (polling backend): %v", err)
	}
	fd.mu.Lock()
	fd.snap = []Instance{inst("a"), inst("b")}
	fd.mu.Unlock()
	insts, err := nextWithTimeout(t, w, ctx)
	if err != nil {
		t.Fatalf("Next after polling refresh: %v", err)
	}
	if len(insts) != 2 {
		t.Errorf("polled Next = %d instances, want 2", len(insts))
	}
}

func TestSubscribeBadNameAndClosed(t *testing.T) {
	r, err := NewResolver(&fakeDiscovery{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Subscribe("", Filter{}); !errors.Is(err, ErrBadName) {
		t.Errorf("Subscribe(\"\") = %v, want ErrBadName", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := r.Subscribe("svc", Filter{}); !errors.Is(err, ErrResolverClosed) {
		t.Errorf("Subscribe after Close = %v, want ErrResolverClosed", err)
	}
}
