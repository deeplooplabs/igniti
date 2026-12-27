package registry_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/registry"
)

type unitShape interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

var _ unitShape = (*registry.Registrar)(nil)

// countingBackend 包装 Memory 记录调用次数，用于验证幂等与心跳行为。
type countingBackend struct {
	inner     *registry.Memory
	registerN atomic.Int32
	heartN    atomic.Int32
	deregN    atomic.Int32
	regErr    error
	heartErr  error
}

func (b *countingBackend) Register(ctx context.Context, inst registry.Instance) error {
	b.registerN.Add(1)
	if b.regErr != nil {
		return b.regErr
	}
	return b.inner.Register(ctx, inst)
}

func (b *countingBackend) Heartbeat(ctx context.Context, inst registry.Instance) error {
	b.heartN.Add(1)
	if b.heartErr != nil {
		return b.heartErr
	}
	return b.inner.Heartbeat(ctx, inst)
}

func (b *countingBackend) Deregister(ctx context.Context, inst registry.Instance) error {
	b.deregN.Add(1)
	return b.inner.Deregister(ctx, inst)
}

func TestRegistrar_DrainDeregisterThenShutdownDoesNotDuplicate(t *testing.T) {
	// 提前 Listen：地址在 Run 之前就已知
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	mem := registry.NewMemory()
	backend := &countingBackend{inner: mem}
	inst := registry.Instance{ID: "i1", Name: "orders", Addr: ln.Addr().String()}
	reg, err := registry.NewRegistrar(backend, inst, registry.WithHeartbeatInterval(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- reg.Run(ctx) }()

	// 等注册生效
	waitCond(t, func() bool {
		list, _ := mem.List(context.Background(), "orders")
		return len(list) == 1
	})

	// 1) 模拟 igniti.WithDrain(reg.Deregister)：摘流时注销，workCtx 尚未取消
	drainCtx, dc := context.WithTimeout(context.Background(), time.Second)
	defer dc()
	if err := reg.Deregister(drainCtx); err != nil {
		t.Fatalf("Deregister() = %v", err)
	}
	list, _ := mem.List(context.Background(), "orders")
	if len(list) != 0 {
		t.Fatalf("摘流注销后 List 应空，得到 %d 个", len(list))
	}
	// Run 还在运行（未取消 ctx），心跳已停：记录心跳数并观察不再增长
	time.Sleep(25 * time.Millisecond)
	hbAfterDeregister := backend.heartN.Load()
	time.Sleep(40 * time.Millisecond)
	if got := backend.heartN.Load(); got != hbAfterDeregister {
		t.Fatalf("注销后心跳仍在续期：%d -> %d", hbAfterDeregister, got)
	}

	// 2) 模拟框架停止阶段调用 Shutdown：不重复注销
	if err := reg.Shutdown(drainCtx); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	if got := backend.deregN.Load(); got != 1 {
		t.Fatalf("后端 Deregister 调用次数 = %d, want 1", got)
	}

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

func TestRegistrar_RegisterFailureReturnsError(t *testing.T) {
	boom := errors.New("consul down")
	backend := &countingBackend{inner: registry.NewMemory(), regErr: boom}
	reg, err := registry.NewRegistrar(backend, registry.Instance{ID: "1", Name: "svc", Addr: "127.0.0.1:80"})
	if err != nil {
		t.Fatal(err)
	}

	err = reg.Run(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("Run() = %v, want wrapped boom", err)
	}
	// 从未成功注册也失败时，Shutdown 不应报错
	if err := reg.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
}

func TestRegistrar_HeartbeatFatalPolicy(t *testing.T) {
	// 默认不致命：心跳失败只记录，Run 继续运行
	backend := &countingBackend{inner: registry.NewMemory(), heartErr: errors.New("flaky")}
	reg, err := registry.NewRegistrar(backend, registry.Instance{ID: "1", Name: "svc", Addr: "127.0.0.1:80"},
		registry.WithHeartbeatInterval(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- reg.Run(ctx) }()
	waitCond(t, func() bool { return backend.heartN.Load() >= 3 })
	select {
	case err := <-runDone:
		t.Fatalf("默认心跳失败不应退出 Run：%v", err)
	default:
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Run() = %v, want nil after cancel", err)
	}

	// WithHeartbeatFatal(true)：心跳失败返回错误
	backend2 := &countingBackend{inner: registry.NewMemory(), heartErr: errors.New("flaky")}
	reg2, err := registry.NewRegistrar(backend2, registry.Instance{ID: "2", Name: "svc", Addr: "127.0.0.1:80"},
		registry.WithHeartbeatInterval(10*time.Millisecond), registry.WithHeartbeatFatal(true))
	if err != nil {
		t.Fatal(err)
	}
	runDone2 := make(chan error, 1)
	go func() { runDone2 <- reg2.Run(context.Background()) }()
	select {
	case err := <-runDone2:
		if err == nil {
			t.Fatal("心跳致命模式应返回非 nil 错误")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("心跳致命模式下 Run 未返回错误")
	}
	if err := reg2.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
}

func TestRegistrar_ConcurrentDeregisterRunsOnce(t *testing.T) {
	backend := &countingBackend{inner: registry.NewMemory()}
	reg, err := registry.NewRegistrar(backend, registry.Instance{ID: "1", Name: "svc", Addr: "127.0.0.1:80"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- reg.Run(ctx) }()
	waitCond(t, func() bool { return backend.registerN.Load() == 1 })

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := reg.Deregister(context.Background()); err != nil {
				t.Errorf("Deregister() = %v", err)
			}
		}()
	}
	wg.Wait()
	if got := backend.deregN.Load(); got != 1 {
		t.Fatalf("并发 Deregister 后后端调用次数 = %d, want 1", got)
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Run() = %v, want nil after cancel", err)
	}
}

func TestMemory_ListWatchAndIsolation(t *testing.T) {
	mem := registry.NewMemory()
	ctx := context.Background()

	// 空服务初始快照
	w, err := mem.Watch(ctx, "orders")
	if err != nil {
		t.Fatal(err)
	}
	snap, err := w.Next(ctx)
	if err != nil || len(snap) != 0 {
		t.Fatalf("初始快照 = %v, %v", snap, err)
	}

	// 注册实例 → Watch 收到快照
	inst := registry.Instance{ID: "1", Name: "orders", Addr: "127.0.0.1:9001", Metadata: map[string]string{"zone": "a"}}
	if err := mem.Register(ctx, inst); err != nil {
		t.Fatal(err)
	}
	snap, err = w.Next(ctx)
	if err != nil || len(snap) != 1 {
		t.Fatalf("注册后快照 = %v, %v", snap, err)
	}
	// 修改返回的 Metadata 不能污染内部状态
	snap[0].Metadata["zone"] = "mutated"
	got, _ := mem.List(ctx, "orders")
	if got[0].Metadata["zone"] != "a" {
		t.Fatal("Metadata 未做深拷贝隔离")
	}

	// Close 幂等，Close 后 Next 返回 ErrClosed
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Next(ctx); !errors.Is(err, registry.ErrClosed) {
		t.Fatalf("Close 后 Next() = %v, want ErrClosed", err)
	}

	// Deregister 幂等
	inst2 := registry.Instance{ID: "ghost", Name: "orders", Addr: "127.0.0.1:1"}
	if err := mem.Deregister(ctx, inst2); err != nil {
		t.Fatal(err)
	}
	// Watch 取消 ctx 后 Next 返回 ctx.Err
	w2, _ := mem.Watch(ctx, "orders")
	w2ctx, cancel2 := context.WithCancel(ctx)
	cancel2()
	if _, err := w2.Next(w2ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("ctx 取消后 Next() = %v", err)
	}
	_ = w2.Close()
}

func waitCond(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("条件在 2s 内未满足")
}
