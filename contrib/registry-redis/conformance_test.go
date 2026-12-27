package registryredis

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/registry"
)

// 本文件是 igniti registry 契约的一致性套件（蓝本 lynx contrib/registry/
// registrytest 的形态；igniti 尚无该公开测试包，故套件内联在本模块，仅用
// registry 的公开契约面——Backend / Discovery / Watcher / ErrClosed——任何
// 满足契约的后端工厂可直接复用）。

// contractBackend 是双面后端（Redis Client 同时实现 Backend 与 Discovery）。
type contractBackend interface {
	registry.Backend
	registry.Discovery
}

// contractFactory 每次调用返回一套全新后端（套件之间互不残留数据）。
type contractFactory func(t *testing.T) contractBackend

func cinst(name, id string) registry.Instance {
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

// TestConformance：Redis 后端对 igniti registry 契约全量自检（miniredis）。
func TestConformance(t *testing.T) {
	factory := func(t *testing.T) contractBackend {
		c, _, _ := newTestBackend(t)
		return c
	}
	testBackendContract(t, factory)
	testDiscoveryContract(t, factory)
	testWatcherContract(t, factory)
}

// testBackendContract 校验 Backend 契约：字段往返、同 ID 覆盖更新、心跳成功、
// 注销不存在的 ID 视为成功、重复注销幂等、注销后下线。
func testBackendContract(t *testing.T, factory contractFactory) {
	t.Run("Backend", func(t *testing.T) {
		be := factory(t)
		ctx := context.Background()

		in := cinst("conf-svc", "i1")
		if err := be.Register(ctx, in); err != nil {
			t.Fatal(err)
		}
		got, err := be.List(ctx, "conf-svc")
		if err != nil {
			t.Fatal(err)
		}
		var ep registry.Endpoint
		var epErr error
		if len(got) == 1 {
			ep, epErr = registry.EndpointOf(got[0], registry.ProtocolHTTP)
		}
		if len(got) != 1 || got[0].ID != in.ID || got[0].Name != in.Name ||
			got[0].Addr != in.Addr || got[0].Status != in.Status ||
			got[0].Metadata["zone"] != "a" || epErr != nil || ep.Addr != "127.0.0.1:8080" {
			t.Fatalf("roundtrip = %+v (ep %v, err %v), want %v", got, ep, epErr, in)
		}

		// 重复 Register 同 ID = 覆盖更新（幂等）。
		updated := cinst("conf-svc", "i1")
		updated.Addr = "10.0.0.1:9090"
		if err := be.Register(ctx, updated); err != nil {
			t.Fatal(err)
		}
		got, err = be.List(ctx, "conf-svc")
		if err != nil || len(got) != 1 || got[0].Addr != updated.Addr {
			t.Fatalf("upsert = %+v (err %v), want single updated instance", got, err)
		}

		// 心跳成功（Redis 语义：键续命）。
		if err := be.Heartbeat(ctx, cinst("conf-svc", "i1")); err != nil {
			t.Fatalf("heartbeat = %v, want nil", err)
		}

		// 注销不存在的 ID = 成功；重复注销 = 成功（幂等）。
		if err := be.Deregister(ctx, cinst("conf-svc", "ghost")); err != nil {
			t.Fatalf("deregister missing = %v, want nil", err)
		}
		if err := be.Deregister(ctx, in); err != nil {
			t.Fatal(err)
		}
		if err := be.Deregister(ctx, in); err != nil {
			t.Fatalf("repeated deregister = %v, want nil", err)
		}
		got, err = be.List(ctx, "conf-svc")
		if err != nil || len(got) != 0 {
			t.Fatalf("after deregister = %+v (err %v), want empty", got, err)
		}
	})
}

// testDiscoveryContract 校验 Discovery 契约：空服务返回空快照、List 返回
// 当前全量、快照与后端状态解耦（改返回值不穿透）。
func testDiscoveryContract(t *testing.T, factory contractFactory) {
	t.Run("Discovery", func(t *testing.T) {
		be := factory(t)
		ctx := context.Background()

		got, err := be.List(ctx, "conf-svc")
		if err != nil || len(got) != 0 {
			t.Fatalf("empty list = %+v (err %v), want empty", got, err)
		}

		for _, id := range []string{"i1", "i2"} {
			if err := be.Register(ctx, cinst("conf-svc", id)); err != nil {
				t.Fatal(err)
			}
		}
		got, err = be.List(ctx, "conf-svc")
		if err != nil || len(got) != 2 {
			t.Fatalf("list = %+v (err %v), want 2", got, err)
		}

		// 快照解耦：修改返回值不影响后端状态，也不影响下次读取。
		got[0].Addr = "mutated"
		again, err := be.List(ctx, "conf-svc")
		if err != nil {
			t.Fatal(err)
		}
		for _, inst := range again {
			if inst.Addr == "mutated" {
				t.Fatalf("snapshot mutation leaked into backend: %+v", again)
			}
		}
	})
}

// testWatcherContract 校验 Watcher 契约：首次 Next 立即返回当前快照（含空）、
// 变更后 Next 收敛到最新全量快照（快速变更按「缓冲 1 最新替换」合并，不排队
// 陈旧推送）、Close 幂等、Close 后 Next 返回 ErrClosed。
func testWatcherContract(t *testing.T, factory contractFactory) {
	t.Run("Watcher", func(t *testing.T) {
		be := factory(t)
		ctx := context.Background()

		w, err := be.Watch(ctx, "conf-svc")
		if err != nil {
			t.Fatal(err)
		}

		snap, err := nextWithin(t, w)
		if err != nil || len(snap) != 0 {
			t.Fatalf("first Next = %v (err %v), want empty", snap, err)
		}

		for _, id := range []string{"i1", "i2", "i3"} {
			if err := be.Register(ctx, cinst("conf-svc", id)); err != nil {
				t.Fatal(err)
			}
		}
		waitForIDs(t, w, []string{"i1", "i2", "i3"}, "watcher did not converge after 3 registers")

		if err := be.Deregister(ctx, cinst("conf-svc", "i1")); err != nil {
			t.Fatal(err)
		}
		waitForIDs(t, w, []string{"i2", "i3"}, "watcher did not converge after deregister")

		if err := w.Close(); err != nil {
			t.Fatalf("watcher Close = %v, want nil", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("second watcher Close = %v, want nil (idempotent)", err)
		}
		if _, err := w.Next(ctx); !errors.Is(err, registry.ErrClosed) {
			t.Fatalf("Next after Close = %v, want ErrClosed", err)
		}
	})
}

// waitForIDs 轮询 Next 直至快照的 ID 集合与期望一致（推送合并语义的收敛点）。
func waitForIDs(t *testing.T, w registry.Watcher, want []string, msg string) {
	t.Helper()
	want = slices.Clone(want)
	slices.Sort(want)
	waitFor(t, 3*time.Second, func() bool {
		snap, err := nextWithin(t, w)
		if err != nil {
			t.Fatalf("convergence Next: %v", err)
		}
		return slices.Equal(idsOf(snap), want)
	}, msg)
}

// idsOf 提取快照的实例 ID 集合（有序）。
func idsOf(snap []registry.Instance) []string {
	out := make([]string, len(snap))
	for i, inst := range snap {
		out[i] = inst.ID
	}
	slices.Sort(out)
	return out
}
