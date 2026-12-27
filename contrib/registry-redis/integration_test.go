package registryredis

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// 集成测试探测本机真实 Redis（默认 127.0.0.1:6379，可用 IGNITI_IT_REDIS_ADDR
// 覆盖），缺 Redis 时静默 Skip——对齐 messageloop 仓库的 Redis 集成测试惯例
// （无 build tag，`go test ./...` 即探测；CI 侧可设 MESSAGELOOP_TEST_REDIS_REQUIRED
// 类门禁，本模块不做强断言）。蓝本 lynx 用 `//go:build integration` tag，此处
// 按消费方惯例改为探测式 skip。
//
// 注意礼貌：共用真实 Redis，全部键走一次性前缀，测试结束 SCAN+DEL 清场，
// 绝不 FLUSHDB。

// integrationRedis 返回可达的真实 Redis 客户端；不可达时 Skip。
func integrationRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("IGNITI_IT_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("no local redis at %s: %v", addr, err)
	}
	return rdb
}

// itPrefix 一次性目录前缀，隔离真实 Redis 上的既有数据。
func itPrefix() string {
	return fmt.Sprintf("igniti-registry-redis-it-%d/", time.Now().UnixNano())
}

// cleanupPrefix 尽力清扫本前缀下的全部键（SCAN + DEL，绝不 FLUSHDB）。
func cleanupPrefix(ctx context.Context, rdb *redis.Client, prefix string) {
	var cursor uint64
	for {
		keys, next, err := rdb.Scan(ctx, cursor, prefix+"*", 100).Result()
		if err != nil {
			return
		}
		if len(keys) > 0 {
			_ = rdb.Del(ctx, keys...).Err()
		}
		cursor = next
		if cursor == 0 {
			return
		}
	}
}

// TestIntegrationConformance：igniti 契约三套件对真实 Redis 全量跑一遍。
func TestIntegrationConformance(t *testing.T) {
	rdb := integrationRedis(t)
	factory := func(t *testing.T) contractBackend {
		// 每次调用独立前缀：套件内多次 factory 互不残留旧数据。
		prefix := itPrefix()
		c := New(rdb, WithKeyPrefix(prefix))
		t.Cleanup(func() {
			_ = c.Close()
			cleanupPrefix(context.Background(), rdb, prefix)
		})
		return c
	}
	testBackendContract(t, factory)
	testDiscoveryContract(t, factory)
	testWatcherContract(t, factory)
}

// TestIntegrationTTLExpiry：真实服务端的键过期链路——无心跳的实例在 TTL
// 后从 List 与 Watch 双通道下线。
func TestIntegrationTTLExpiry(t *testing.T) {
	rdb := integrationRedis(t)
	prefix := itPrefix()
	c := New(rdb,
		WithKeyPrefix(prefix),
		WithTTL(1*time.Second),
		WithWatchFallbackInterval(300*time.Millisecond),
	)
	t.Cleanup(func() {
		_ = c.Close()
		cleanupPrefix(context.Background(), rdb, prefix)
	})

	ctx := context.Background()
	inst := cinst("redis-it", "i1")
	if err := c.Register(ctx, inst); err != nil {
		t.Fatal(err)
	}

	w, err := c.Watch(ctx, inst.Name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	if snap, err := nextWithin(t, w); err != nil || len(snap) != 1 {
		t.Fatalf("first snapshot = %v (err %v), want 1", snap, err)
	}
	if got, err := c.List(ctx, inst.Name); err != nil || len(got) != 1 {
		t.Fatalf("List = %v (err %v), want 1", got, err)
	}

	// 越过 TTL（无心跳）：List 立即下线，Watch 由兜底 tick 收敛。
	time.Sleep(1500 * time.Millisecond)
	if got, err := c.List(ctx, inst.Name); err != nil || len(got) != 0 {
		t.Fatalf("List after ttl = %v (err %v), want none", got, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if snap, err := nextWithin(t, w); err == nil && len(snap) == 0 {
			return // Watcher 观察到下线，链路闭环
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("watcher did not observe expiry within deadline")
}
