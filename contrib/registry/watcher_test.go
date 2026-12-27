package registry

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// TestWatcherBaseFirstCalledOnce：first 只在首次 Next 调用一次，后续
// Next 走推送路径。
func TestWatcherBaseFirstCalledOnce(t *testing.T) {
	c := NewWatcherBase[string](context.Background(), nil)
	var calls atomic.Int32
	first := func() ([]string, error) {
		calls.Add(1)
		return []string{"first"}, nil
	}
	if got, err := c.Next(context.Background(), first); err != nil || len(got) != 1 || got[0] != "first" {
		t.Fatalf("first Next = %v, %v", got, err)
	}
	c.Push([]string{"second"})
	got, err := c.Next(context.Background(), first)
	if err != nil || len(got) != 1 || got[0] != "second" {
		t.Fatalf("second Next = %v, %v", got, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("first called %d times, want 1", calls.Load())
	}
}

// TestWatcherBasePushCoalesces：推送缓冲 1 最新替换——连续推送不消费时
// 只保留最新值。
func TestWatcherBasePushCoalesces(t *testing.T) {
	c := NewWatcherBase[string](context.Background(), nil)
	c.Push([]string{"old"})
	c.Push([]string{"new"})
	got, err := c.Next(context.Background(), nil)
	if err != nil || len(got) != 1 || got[0] != "new" {
		t.Fatalf("Next = %v, %v, want [new]", got, err)
	}
}

// TestWatcherBaseCloseIdempotent：Close 幂等、onStop 恰好一次、之后 Next
// 返回 ErrClosed。
func TestWatcherBaseCloseIdempotent(t *testing.T) {
	var stops atomic.Int32
	c := NewWatcherBase[string](context.Background(), func() { stops.Add(1) })
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if stops.Load() != 1 {
		t.Fatalf("onStop called %d times, want 1", stops.Load())
	}
	if _, err := c.Next(context.Background(), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Next after Close = %v, want ErrClosed", err)
	}
}

// TestWatcherBaseLifecycleCtxCancel：生命周期 ctx（构造时注入）取消让
// 阻塞中的 Next 返回 ctx.Err()。
func TestWatcherBaseLifecycleCtxCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := NewWatcherBase[string](ctx, nil)
	cancel()
	if _, err := c.Next(context.Background(), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Next = %v, want context.Canceled", err)
	}
}

// TestWatcherBaseCallerCtxCancel：调用方 ctx 取消同样唤醒阻塞中的 Next，
// 返回调用方 ctx 的错误（生命周期 ctx 未取消时不得吞掉）。
func TestWatcherBaseCallerCtxCancel(t *testing.T) {
	c := NewWatcherBase[string](context.Background(), nil)
	callerCtx, cancel := context.WithCancel(context.Background())
	go func() {
		<-time.After(20 * time.Millisecond)
		cancel()
	}()
	_, err := c.Receive(callerCtx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Receive = %v, want context.Canceled", err)
	}
}

// TestWatcherBaseStopPrecedesPush：Close 之后挂起推送不交付（停止是
// 权威裁决）。
func TestWatcherBaseStopPrecedesPush(t *testing.T) {
	c := NewWatcherBase[string](context.Background(), nil)
	c.Push([]string{"pending"})
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Next(context.Background(), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Next = %v, want ErrClosed (pending push must be dropped)", err)
	}
}

// TestWatcherBaseDrainAndReceive：Drain 排空未消费推送；Receive 等待下一次。
func TestWatcherBaseDrainAndReceive(t *testing.T) {
	c := NewWatcherBase[string](context.Background(), nil)
	c.Push([]string{"stale"})
	c.Drain()
	c.Push([]string{"fresh"})
	got, err := c.Receive(context.Background())
	if err != nil || len(got) != 1 || got[0] != "fresh" {
		t.Fatalf("Receive = %v, %v, want [fresh]", got, err)
	}
}

// sessionInstance 构造带完整字段的实例（相等判定的字段矩阵用）。
func sessionInstance(id string) Instance {
	return Instance{
		Name:   "svc",
		ID:     id,
		Addr:   id + ":7000",
		Status: StatusPassing,
		Endpoints: []Endpoint{
			{Protocol: ProtocolHTTP, Addr: id + ":8080"},
			{Protocol: ProtocolGRPC, Addr: id + ":9090"},
		},
		Metadata: map[string]string{"region": "cn"},
	}
}

// TestCanonicalSnapshotEquality 钉住规范相等的全字段、顺序无关语义：
// 实例/Endpoints 顺序打乱视为相等；任一字段变化必须被发现。
func TestCanonicalSnapshotEquality(t *testing.T) {
	base := []Instance{sessionInstance("b"), sessionInstance("a")}
	shuffled := []Instance{sessionInstance("a"), sessionInstance("b")}
	// 打乱端点顺序（规范化应消除差异）。
	slices.Reverse(shuffled[0].Endpoints)
	shuffled[0].Metadata = map[string]string{"region": "cn"} // map 无序，等值

	if !snapshotsEqual(canonicalSnapshot(base), canonicalSnapshot(shuffled)) {
		t.Fatal("order-only differences must compare equal after canonicalization")
	}

	mutations := []struct {
		name   string
		mutate func([]Instance)
	}{
		{"status", func(s []Instance) { s[0].Status = StatusWarning }},
		{"addr", func(s []Instance) { s[0].Addr = "other:7000" }},
		{"endpoints", func(s []Instance) { s[0].Endpoints = s[0].Endpoints[:1] }},
		{"endpoint addr", func(s []Instance) { s[0].Endpoints[0].Addr = "other:8080" }},
		{"metadata", func(s []Instance) { s[0].Metadata = map[string]string{"region": "us"} }},
		{"name", func(s []Instance) { s[0].Name = "other" }},
	}
	for _, m := range mutations {
		got := canonicalSnapshot(base)
		m.mutate(got)
		if snapshotsEqual(canonicalSnapshot(base), got) {
			t.Errorf("%s change must be detected", m.name)
		}
	}

	// 深拷贝：规范化输出与输入不共享内部切片/映射。
	raw := []Instance{sessionInstance("a")}
	canon := canonicalSnapshot(raw)
	canon[0].Endpoints[0].Addr = "mutated"
	canon[0].Metadata["region"] = "mutated"
	if raw[0].Endpoints[0].Addr != "a:8080" || raw[0].Metadata["region"] != "cn" {
		t.Fatal("canonicalSnapshot must deep-copy instance internals")
	}
}

// TestCanonicalSnapshotSortsEndpoints：Endpoints 按 (protocol, addr) 排序，
// 同协议多端点的顺序在规范形态中确定。
func TestCanonicalSnapshotSortsEndpoints(t *testing.T) {
	in := []Instance{{
		ID:     "a",
		Status: StatusPassing,
		Endpoints: []Endpoint{
			{Protocol: ProtocolGRPC, Addr: "b:9090"},
			{Protocol: ProtocolHTTP, Addr: "z:8080"},
			{Protocol: ProtocolGRPC, Addr: "a:9090"},
			{Protocol: ProtocolHTTP, Addr: "a:8080"},
		},
	}}
	out := canonicalSnapshot(in)
	want := []Endpoint{
		{Protocol: ProtocolGRPC, Addr: "a:9090"},
		{Protocol: ProtocolGRPC, Addr: "b:9090"},
		{Protocol: ProtocolHTTP, Addr: "a:8080"},
		{Protocol: ProtocolHTTP, Addr: "z:8080"},
	}
	if !slices.Equal(out[0].Endpoints, want) {
		t.Fatalf("endpoints not canonicalized: %+v", out[0].Endpoints)
	}
}
