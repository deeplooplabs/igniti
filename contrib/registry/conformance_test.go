package registry

import (
	"context"
	"errors"
	"testing"
	"time"
)

// passing 构造一条合法的 Passing 实例（无主端点、仅协议化端点——同时
// 锁定 Validate 放宽后「endpoints-only 注册」的常规路径）。
func passing(name, id string, endpoints ...Endpoint) Instance {
	return Instance{
		Name:      name,
		ID:        id,
		Status:    StatusPassing,
		Endpoints: endpoints,
	}
}

// ids 返回实例列表的 ID 序列（测试断言用）。
func ids(instances []Instance) []string {
	out := make([]string, 0, len(instances))
	for _, inst := range instances {
		out = append(out, inst.ID)
	}
	return out
}

// backendFactory 每次调用返回一个全新后端（本包当前只有 Memory 一个
// 后端；后续外部后端可按同一形态接入契约套件）。
type backendFactory func(t *testing.T) (Backend, Discovery)

func memoryFactory(t *testing.T) (Backend, Discovery) {
	t.Helper()
	m := NewMemory()
	return m, m
}

// TestMemoryConformance 把内存后端接入契约套件（conformance 形态：
// 后端在自己的测试里用工厂接入，契约从注释搬进可执行断言）。
func TestMemoryConformance(t *testing.T) {
	factory := func(t *testing.T) (Backend, Discovery) {
		return memoryFactory(t)
	}
	t.Run("Backend", func(t *testing.T) { conformanceBackend(t, factory) })
	t.Run("Discovery", func(t *testing.T) { conformanceDiscovery(t, factory) })
	t.Run("Watcher", func(t *testing.T) { conformanceWatcher(t, factory) })
}

// conformanceBackend 钉住写接口契约：Register 校验实例、按 ID upsert、
// Deregister 幂等（不存在视为成功）、Heartbeat 无 TTL 语义。
func conformanceBackend(t *testing.T, factory backendFactory) {
	t.Helper()
	backend, _ := factory(t)
	ctx := context.Background()

	// Register 校验：缺 name / 缺 id / 既无 Addr 又无 Endpoints 一律拒绝。
	for _, bad := range []Instance{
		{ID: "i1", Addr: "127.0.0.1:80"},
		{Name: "svc", Addr: "127.0.0.1:80"},
		{Name: "svc", ID: "i1"},
	} {
		if err := backend.Register(ctx, bad); err == nil {
			t.Errorf("Register(%+v) must fail Validate", bad)
		}
	}

	// Addr-only 注册（Registrar 形态）。
	addrOnly := Instance{ID: "addr-1", Name: ServiceNameConformance, Addr: "127.0.0.1:80"}
	if err := backend.Register(ctx, addrOnly); err != nil {
		t.Fatalf("Register(addr-only): %v", err)
	}
	if err := backend.Heartbeat(ctx, addrOnly); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	// Endpoints-only 注册（Validate 放宽路径）。
	epOnly := passing(ServiceNameConformance, "ep-1",
		Endpoint{Protocol: ProtocolGRPC, Addr: "127.0.0.1:9090"})
	if err := backend.Register(ctx, epOnly); err != nil {
		t.Fatalf("Register(endpoints-only): %v", err)
	}

	// 同 ID 二次注册：last-write-wins upsert。
	epOnly.Endpoints = []Endpoint{{Protocol: ProtocolGRPC, Addr: "127.0.0.2:9090"}}
	if err := backend.Register(ctx, epOnly); err != nil {
		t.Fatalf("re-Register: %v", err)
	}

	// Deregister 幂等：不存在的 ID 视为成功。
	if err := backend.Deregister(ctx, Instance{Name: ServiceNameConformance, ID: "ghost"}); err != nil {
		t.Errorf("Deregister(ghost) = %v, want nil", err)
	}
	if err := backend.Deregister(ctx, addrOnly); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	if err := backend.Deregister(ctx, addrOnly); err != nil {
		t.Fatalf("second Deregister (idempotent): %v", err)
	}

	// ctx 取消即刻生效。
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := backend.Register(canceled, epOnly); !errors.Is(err, context.Canceled) {
		t.Errorf("Register(canceled ctx) = %v, want context.Canceled", err)
	}
}

// conformanceDiscovery 钉住读接口契约：List 返回深拷贝快照（Endpoints/
// Metadata 隔离），空服务返回空切片 + nil，注册后字段原生往返。
func conformanceDiscovery(t *testing.T, factory backendFactory) {
	t.Helper()
	_, disc := factory(t)
	ctx := context.Background()

	// 空服务：空切片 + nil error（「当前无实例」）。
	got, err := disc.List(ctx, ServiceNameConformance)
	if err != nil {
		t.Fatalf("List(empty): %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("List(empty) = %v, want empty", ids(got))
	}

	inst := passing(ServiceNameConformance, "i1",
		Endpoint{Protocol: ProtocolHTTP, Addr: "10.0.0.1:8080"},
		Endpoint{Protocol: ProtocolGRPC, Addr: "10.0.0.1:9090"},
	)
	inst.Metadata = map[string]string{"zone": "a"}

	backend := disc.(Backend)
	if err := backend.Register(ctx, inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// 注册后调用方改原实例不影响目录。
	inst.Endpoints[0].Addr = "changed:1"
	inst.Metadata["zone"] = "changed"

	got, err = disc.List(ctx, ServiceNameConformance)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("List = %v, want 1 instance", ids(got))
	}
	full := got[0]
	if full.ID != "i1" || full.Status != StatusPassing {
		t.Fatalf("fields not round-tripped: %+v", full)
	}
	if len(full.Endpoints) != 2 || full.Endpoints[0].Protocol != ProtocolHTTP ||
		full.Endpoints[0].Addr != "10.0.0.1:8080" || full.Endpoints[1].Addr != "10.0.0.1:9090" {
		t.Fatalf("endpoints not round-tripped in order: %+v", full.Endpoints)
	}
	if full.Metadata["zone"] != "a" {
		t.Fatalf("metadata not round-tripped: %+v", full.Metadata)
	}

	// 篡改返回的快照不影响后端。
	full.Endpoints[0].Addr = "hacked:1"
	full.Metadata["zone"] = "hacked"
	again, err := disc.List(ctx, ServiceNameConformance)
	if err != nil {
		t.Fatal(err)
	}
	if again[0].Endpoints[0].Addr != "10.0.0.1:8080" || again[0].Metadata["zone"] != "a" {
		t.Fatalf("snapshot mutated backend state: %+v", again[0])
	}
}

// conformanceWatcher 钉住 Watcher 契约：首个 Next 立即返回当前快照（含
// 空列表）；变更推送最新全量快照；空快照立即生效；Close 幂等且之后
// Next 返回 ErrClosed；ctx 取消唤醒阻塞中的 Next。
func conformanceWatcher(t *testing.T, factory backendFactory) {
	t.Helper()
	_, disc := factory(t)
	backend := disc.(Backend)
	ctx := context.Background()

	w, err := disc.Watch(ctx, ServiceNameConformance)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	// 首次 Next 立即返回当前快照：空服务也要立即给空列表。
	snap, err := w.Next(ctx)
	if err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if len(snap) != 0 {
		t.Fatalf("want empty initial snapshot, got %v", ids(snap))
	}

	if err := backend.Register(ctx, passing(ServiceNameConformance, "i1",
		Endpoint{Protocol: ProtocolHTTP, Addr: "10.0.0.1:8080"})); err != nil {
		t.Fatal(err)
	}
	snap, err = w.Next(ctx)
	if err != nil {
		t.Fatalf("Next after register: %v", err)
	}
	if len(snap) != 1 || snap[0].ID != "i1" {
		t.Fatalf("want [i1], got %v", ids(snap))
	}

	// 空快照立即生效：Deregister 后推送空列表，不回退旧非空列表。
	if err := backend.Deregister(ctx, Instance{Name: ServiceNameConformance, ID: "i1"}); err != nil {
		t.Fatal(err)
	}
	snap, err = w.Next(ctx)
	if err != nil {
		t.Fatalf("Next after deregister: %v", err)
	}
	if len(snap) != 0 {
		t.Fatalf("want empty snapshot after deregister, got %v", ids(snap))
	}

	// ctx 取消唤醒阻塞中的 Next。
	blocked := make(chan error, 1)
	go func() {
		_, err := w.Next(ctx)
		blocked <- err
	}()
	time.Sleep(20 * time.Millisecond) // 给 Next 进入阻塞的时间
	select {
	case err := <-blocked:
		t.Fatalf("Next without change should block, got %v", err)
	default:
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-blocked:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Next after Close = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Next did not unblock on Close")
	}

	// Close 幂等；之后 Next 返回 ErrClosed。
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := w.Next(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Next after Close = %v, want ErrClosed", err)
	}
}

// ServiceNameConformance 是契约套件使用的服务名。
const ServiceNameConformance = "conformance-svc"
