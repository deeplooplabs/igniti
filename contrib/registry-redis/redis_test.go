package registryredis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/deeplooplabs/igniti/contrib/registry"
)

// newTestBackend 起一个 miniredis 并构造后端（hermetic，不依赖真实 Redis）；
// 返回裸客户端供断言键布局，连接清理由 t.Cleanup 负责。
func newTestBackend(t *testing.T, opts ...Option) (*Client, *redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return New(rdb, opts...), rdb, mr
}

func inst(name, id string) registry.Instance {
	return registry.Instance{
		Name:   name,
		ID:     id,
		Addr:   "127.0.0.1:8080",
		Status: registry.StatusPassing,
		Endpoints: []registry.Endpoint{
			{Protocol: registry.ProtocolHTTP, Addr: "127.0.0.1:8080"},
		},
		Metadata: map[string]string{"zone": "a"},
	}
}

// nextWithin 以超时保护执行一次 Next（阻塞语义的失败保护）。
func nextWithin(t *testing.T, w registry.Watcher) ([]registry.Instance, error) {
	t.Helper()
	type result struct {
		insts []registry.Instance
		err   error
	}
	ch := make(chan result, 1)
	go func() {
		insts, err := w.Next(context.Background())
		ch <- result{insts, err}
	}()
	select {
	case r := <-ch:
		return r.insts, r.err
	case <-time.After(5 * time.Second):
		t.Fatal("Next() did not return within timeout")
		return nil, nil
	}
}

// waitFor 以 50ms 步进轮询断言条件成立（兜底 tick / 异步推送的同步点）。
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal(msg)
}

// TestBadInput：缺名缺 ID 的写路径输入与空服务名的读路径统一返回
// registry.ErrBadName（Register 另走 Instance.Validate，错误为描述性 error）。
func TestBadInput(t *testing.T) {
	c, _, _ := newTestBackend(t)
	ctx := context.Background()
	if err := c.Register(ctx, registry.Instance{ID: "i1"}); err == nil {
		t.Error("Register(no name) = nil error, want rejected")
	}
	if err := c.Register(ctx, registry.Instance{Name: "svc"}); err == nil {
		t.Error("Register(no id) = nil error, want rejected")
	}
	if err := c.Deregister(ctx, registry.Instance{Name: "svc"}); !errors.Is(err, registry.ErrBadName) {
		t.Errorf("Deregister(no id) = %v, want ErrBadName", err)
	}
	if err := c.Heartbeat(ctx, registry.Instance{ID: "i1"}); !errors.Is(err, registry.ErrBadName) {
		t.Errorf("Heartbeat(no name) = %v, want ErrBadName", err)
	}
	if _, err := c.List(ctx, ""); !errors.Is(err, registry.ErrBadName) {
		t.Errorf("List(empty service) = %v, want ErrBadName", err)
	}
	if _, err := c.Watch(ctx, ""); !errors.Is(err, registry.ErrBadName) {
		t.Errorf("Watch(empty service) = %v, want ErrBadName", err)
	}
}

// TestRegisterUpsert：同 ID 重复注册是 last-write-wins upsert，目录始终一条，
// 全部字段（含 Endpoints）以最新注册为准（Backend 幂等契约）。
func TestRegisterUpsert(t *testing.T) {
	c, _, _ := newTestBackend(t)
	ctx := context.Background()
	if err := c.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}
	updated := inst("svc", "i1")
	updated.Endpoints = []registry.Endpoint{{Protocol: registry.ProtocolGRPC, Addr: "10.0.0.1:9090"}}
	if err := c.Register(ctx, updated); err != nil {
		t.Fatal(err)
	}
	got, err := c.List(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("upsert = %+v, want single instance", got)
	}
	ep, err := registry.EndpointOf(got[0], registry.ProtocolGRPC)
	if err != nil || ep.Addr != "10.0.0.1:9090" {
		t.Fatalf("upsert endpoints = %v (err %v), want grpc 10.0.0.1:9090", got[0].Endpoints, err)
	}
}

// TestTTLOfflineAndLazyCleanup：键过期即下线（List 不可见），索引成员由
// 同一次读惰性清除，不残留。
func TestTTLOfflineAndLazyCleanup(t *testing.T) {
	c, rdb, mr := newTestBackend(t, WithTTL(300*time.Millisecond))
	ctx := context.Background()
	if err := c.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}

	mr.FastForward(500 * time.Millisecond)

	got, err := c.List(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("after expiry got %+v, want none", got)
	}
	members, err := rdb.SMembers(ctx, c.indexKey("svc")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 0 {
		t.Fatalf("index after lazy cleanup = %v, want empty", members)
	}
}

// TestHeartbeatRenewAndExpired：Heartbeat 续命后实例在超过原注册窗口仍在线；
// 键过期后 Heartbeat 返回 registry.ErrNotRegistered（Consul TTL check 失败
// 同语义）。
func TestHeartbeatRenewAndExpired(t *testing.T) {
	c, _, mr := newTestBackend(t, WithTTL(2*time.Second))
	ctx := context.Background()
	if err := c.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}

	mr.FastForward(1500 * time.Millisecond) // 距注册 1.5s，无续命必剩 0.5s
	if err := c.Heartbeat(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}
	mr.FastForward(1600 * time.Millisecond) // 距续命 1.6s、距注册 3.1s：续命后仍在线

	got, err := c.List(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("after renew got %+v, want 1 instance", got)
	}

	mr.FastForward(600 * time.Millisecond) // 距续命 2.2s > ttl：过期
	err = c.Heartbeat(ctx, inst("svc", "i1"))
	if !errors.Is(err, registry.ErrNotRegistered) {
		t.Fatalf("heartbeat after expiry = %v, want ErrNotRegistered", err)
	}
}

// TestDeregisterIdempotent：注销存在的实例后 List 下线；注销不存在的 ID
// 与重复注销均视为成功（Backend 幂等契约）。
func TestDeregisterIdempotent(t *testing.T) {
	c, _, _ := newTestBackend(t)
	ctx := context.Background()
	if err := c.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Deregister(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Deregister(ctx, inst("svc", "i1")); err != nil {
		t.Fatalf("repeated deregister = %v, want nil", err)
	}
	if err := c.Deregister(ctx, inst("svc", "ghost")); err != nil {
		t.Fatalf("deregister missing id = %v, want nil", err)
	}
	got, err := c.List(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("after deregister got %+v, want none", got)
	}
}

// TestWatchPushOnChange：Watch 走 Pub/Sub 推送——注册/注销后快照在下一个
// Next 即可见，无需等兜底 tick；首次 Next 立即返回当前快照。
func TestWatchPushOnChange(t *testing.T) {
	c, _, _ := newTestBackend(t)
	ctx := context.Background()
	if err := c.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}

	w, err := c.Watch(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	snap, err := nextWithin(t, w)
	if err != nil || len(snap) != 1 {
		t.Fatalf("first Next = %v (err %v), want 1", snap, err)
	}

	if err := c.Register(ctx, inst("svc", "i2")); err != nil {
		t.Fatal(err)
	}
	snap, err = nextWithin(t, w)
	if err != nil || len(snap) != 2 {
		t.Fatalf("after register = %v (err %v), want 2", snap, err)
	}

	if err := c.Deregister(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}
	snap, err = nextWithin(t, w)
	if err != nil || len(snap) != 1 || snap[0].ID != "i2" {
		t.Fatalf("after deregister = %v (err %v), want [i2]", snap, err)
	}
}

// TestWatchMergesRapidChanges：多次快速变更不会排队陈旧快照——积压推送
// 按「缓冲 1 最新替换」合并，调用方持续 Next 必然收敛到最新全量快照
// （Watcher 合并契约；推送模型下中间态允许被跳过，但不允许回退）。
func TestWatchMergesRapidChanges(t *testing.T) {
	c, _, _ := newTestBackend(t)
	ctx := context.Background()

	w, err := c.Watch(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	snap, err := nextWithin(t, w)
	if err != nil || len(snap) != 0 {
		t.Fatalf("first Next = %v (err %v), want empty", snap, err)
	}

	for _, id := range []string{"i1", "i2", "i3"} {
		if err := c.Register(ctx, inst("svc", id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Deregister(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool {
		snap, err = nextWithin(t, w)
		if err != nil {
			t.Fatalf("merge Next: %v", err)
		}
		return len(snap) == 2 && snap[0].ID == "i2" && snap[1].ID == "i3"
	}, "watcher did not converge to latest full snapshot [i2 i3]")
}

// TestWatchFallbackCatchesExpiry：键过期不发 Pub/Sub 事件，兜底 tick 必须
// 让 Watcher 看到实例下线——这是 fallback 通道存在的根本理由。
func TestWatchFallbackCatchesExpiry(t *testing.T) {
	c, _, mr := newTestBackend(t,
		WithTTL(300*time.Millisecond),
		WithWatchFallbackInterval(100*time.Millisecond),
	)
	ctx := context.Background()
	if err := c.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}

	w, err := c.Watch(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	snap, err := nextWithin(t, w)
	if err != nil || len(snap) != 1 {
		t.Fatalf("first Next = %v (err %v), want 1", snap, err)
	}

	mr.FastForward(500 * time.Millisecond)

	waitFor(t, 3*time.Second, func() bool {
		snap, err := nextWithin(t, w)
		if err != nil {
			t.Fatalf("fallback Next: %v", err)
		}
		return len(snap) == 0
	}, "watcher did not observe expiry via fallback tick")
}

// TestKeyPrefixIsolation：不同 key_prefix 的两套目录在同一 Redis 上互不可见。
func TestKeyPrefixIsolation(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	appA := New(rdb, WithKeyPrefix("app-a/"))
	appB := New(rdb, WithKeyPrefix("app-b/"))
	ctx := context.Background()
	if err := appA.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}

	got, err := appB.List(ctx, "svc")
	if err != nil || len(got) != 0 {
		t.Fatalf("appB sees appA's instance: %v (err %v)", got, err)
	}
	got, err = appA.List(ctx, "svc")
	if err != nil || len(got) != 1 {
		t.Fatalf("appA lost its instance: %v (err %v)", got, err)
	}
}

// TestCorruptInstanceSkippedAndEvicted：实例键内容损坏（非 JSON）时读路径
// 跳过该成员并从索引移出，其余实例不受影响。
func TestCorruptInstanceSkippedAndEvicted(t *testing.T) {
	c, rdb, _ := newTestBackend(t)
	ctx := context.Background()
	if err := c.Register(ctx, inst("svc", "good")); err != nil {
		t.Fatal(err)
	}
	// 直接写入损坏数据模拟半写/人工误操作。
	if err := rdb.Set(ctx, c.instanceKey("svc", "bad"), "{not-json", time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.SAdd(ctx, c.indexKey("svc"), "bad").Err(); err != nil {
		t.Fatal(err)
	}

	got, err := c.List(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != "good" {
		t.Fatalf("got %+v, want only [good]", got)
	}
	members, err := rdb.SMembers(ctx, c.indexKey("svc")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(members, []string{"good"}) {
		t.Fatalf("index after eviction = %v, want [good]", members)
	}
}

// TestKeyLayout：键与频道的布局固定为 {prefix}instance|service|events/...，
// 供外部排障与多套目录隔离审查（默认前缀 igniti/registry/）。
func TestKeyLayout(t *testing.T) {
	c, rdb, _ := newTestBackend(t, WithKeyPrefix("p/"))
	ctx := context.Background()
	if err := c.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"p/instance/svc/i1", "p/service/svc"} {
		if n, err := rdb.Exists(ctx, key).Result(); err != nil || n != 1 {
			t.Fatalf("key %s missing (n=%d, err=%v)", key, n, err)
		}
	}
	ttl, err := rdb.TTL(ctx, "p/instance/svc/i1").Result()
	if err != nil || ttl <= 0 || ttl > defaultTTL+time.Second {
		t.Fatalf("instance key ttl = %v (err %v), want within default ttl", ttl, err)
	}
	if _, err := rdb.PubSubNumSub(ctx, "p/events/svc").Result(); err != nil {
		t.Fatalf("events channel inspect: %v", err)
	}
}

// TestValueIsWholeInstanceJSON：实例键的值是 Instance 整体 JSON（含全部
// 字段，含 Endpoints）——后端不挑字段序列化，模型未来新增字段随整体
// 编解码自然透传。
func TestValueIsWholeInstanceJSON(t *testing.T) {
	c, rdb, _ := newTestBackend(t)
	ctx := context.Background()
	if err := c.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatal(err)
	}
	raw, err := rdb.Get(ctx, c.instanceKey("svc", "i1")).Bytes()
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"ID", "Name", "Addr", "Endpoints", "Status", "Metadata"} {
		if _, ok := m[field]; !ok {
			t.Fatalf("instance json missing field %s: %s", field, raw)
		}
	}
}

// TestForwardCompatUnknownFields：读路径容忍未知字段——由新版本后端写入
// 的 JSON（携带当前 Instance 没有的字段）可被解码，已知字段（含 Endpoints
// 的 Protocol/Addr 形态）无损。
func TestForwardCompatUnknownFields(t *testing.T) {
	c, rdb, _ := newTestBackend(t)
	ctx := context.Background()
	forward := `{"ID":"i1","Name":"svc","Addr":"127.0.0.1:8080","Status":"passing",` +
		`"Endpoints":[{"Protocol":"grpc","Addr":"127.0.0.1:9090"}],` +
		`"Metadata":{"zone":"a"},"Weight":100}`
	if err := rdb.Set(ctx, c.instanceKey("svc", "i1"), forward, time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.SAdd(ctx, c.indexKey("svc"), "i1").Err(); err != nil {
		t.Fatal(err)
	}
	got, err := c.List(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != "i1" || got[0].Addr != "127.0.0.1:8080" ||
		got[0].Status != registry.StatusPassing {
		t.Fatalf("forward-compat decode = %+v, want known fields preserved", got)
	}
	ep, err := registry.EndpointOf(got[0], registry.ProtocolGRPC)
	if err != nil || ep.Addr != "127.0.0.1:9090" {
		t.Fatalf("endpoints decode = %v (err %v), want grpc 127.0.0.1:9090", got[0].Endpoints, err)
	}
}

// TestCloseStopsWatchersAndRejects：Client.Close 幂等；关闭后 Register /
// List / Watch 返回 ErrClosed，阻塞中的 Next 被唤醒并返回 ErrClosed；
// 注入的客户端不被关闭（caller-built 契约）。
func TestCloseStopsWatchersAndRejects(t *testing.T) {
	c, rdb, _ := newTestBackend(t)
	ctx := context.Background()

	w, err := c.Watch(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nextWithin(t, w); err != nil {
		t.Fatal(err)
	}

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil (idempotent)", err)
	}
	if err := c.Register(ctx, inst("svc", "i1")); !errors.Is(err, registry.ErrClosed) {
		t.Errorf("Register after Close = %v, want ErrClosed", err)
	}
	if _, err := c.List(ctx, "svc"); !errors.Is(err, registry.ErrClosed) {
		t.Errorf("List after Close = %v, want ErrClosed", err)
	}
	if _, err := c.Watch(ctx, "svc"); !errors.Is(err, registry.ErrClosed) {
		t.Errorf("Watch after Close = %v, want ErrClosed", err)
	}
	if err := c.Heartbeat(ctx, inst("svc", "i1")); !errors.Is(err, registry.ErrClosed) {
		t.Errorf("Heartbeat after Close = %v, want ErrClosed", err)
	}
	if err := c.Deregister(ctx, inst("svc", "i1")); !errors.Is(err, registry.ErrClosed) {
		t.Errorf("Deregister after Close = %v, want ErrClosed", err)
	}
	if _, err := w.Next(ctx); !errors.Is(err, registry.ErrClosed) {
		t.Errorf("watcher Next after Close = %v, want ErrClosed", err)
	}
	if err := w.Close(); err != nil {
		t.Errorf("watcher Close after client Close = %v, want nil", err)
	}
	// caller-built 契约：Close 之后客户端连接仍可用。
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("injected client must stay open after Close: %v", err)
	}
}

// TestWatcherCloseIdempotent：Watcher.Close 幂等且不影响 Client 其他能力。
func TestWatcherCloseIdempotent(t *testing.T) {
	c, _, _ := newTestBackend(t)
	ctx := context.Background()
	w, err := c.Watch(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second watcher Close = %v, want nil", err)
	}
	if err := c.Register(ctx, inst("svc", "i1")); err != nil {
		t.Fatalf("client must stay usable after watcher Close: %v", err)
	}
	if _, err := c.List(ctx, "svc"); err != nil {
		t.Fatalf("client List after watcher Close: %v", err)
	}
}

// TestOptionsIgnoreInvalid：非法选项值（空前缀 / 非正 TTL 与间隔 / nil logger）
// 被忽略，保持默认值。
func TestOptionsIgnoreInvalid(t *testing.T) {
	c := New(nil, WithKeyPrefix(""), WithTTL(0), WithTTL(-time.Second),
		WithWatchFallbackInterval(0), WithLogger(nil))
	if c.keyPrefix != defaultKeyPrefix || c.ttl != defaultTTL || c.watchFallback != defaultWatchFallbackInterval {
		t.Fatalf("defaults not kept: prefix=%q ttl=%v fallback=%v", c.keyPrefix, c.ttl, c.watchFallback)
	}
}
