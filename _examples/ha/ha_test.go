package main

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/cluster"
	"github.com/deeplooplabs/igniti/contrib/registry"
)

type termSpan struct {
	node       string
	start, end time.Time
}

// termTracker 并发安全记录任期区间与同时在跑的任期峰值。
type termTracker struct {
	mu        sync.Mutex
	spans     []termSpan
	maxActive int
}

func (t *termTracker) onTerm(nodeID string, start bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if start {
		t.spans = append(t.spans, termSpan{node: nodeID, start: now})
		active := 0
		for _, s := range t.spans {
			if s.end.IsZero() {
				active++
			}
		}
		if active > t.maxActive {
			t.maxActive = active
		}
		return
	}
	// 结束该节点当前未闭合的任期（SingleTon 同节点任期严格串行，最多只有一个未闭合区间）
	for i := len(t.spans) - 1; i >= 0; i-- {
		if t.spans[i].node == nodeID && t.spans[i].end.IsZero() {
			t.spans[i].end = now
			break
		}
	}
}

func (t *termTracker) activeNow() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for _, s := range t.spans {
		if s.end.IsZero() {
			n++
		}
	}
	return n
}

func (t *termTracker) currentLeader() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.spans) - 1; i >= 0; i-- {
		if t.spans[i].end.IsZero() {
			return t.spans[i].node
		}
	}
	return ""
}

func (tr *termTracker) checkNoOverlap(t *testing.T) {
	t.Helper()
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for i := 0; i < len(tr.spans); i++ {
		for j := i + 1; j < len(tr.spans); j++ {
			a, b := tr.spans[i], tr.spans[j]
			if a.end.IsZero() || b.end.IsZero() {
				continue
			}
			// 两个闭区间不相交：a 在 b 开始前结束，或 b 在 a 开始前结束
			if a.start.Before(b.end) && b.start.Before(a.end) {
				t.Fatalf("overlapping leadership terms (双跑!): %+v vs %+v", a, b)
			}
		}
	}
	if tr.maxActive > 1 {
		t.Fatalf("max concurrent terms = %d, want <= 1", tr.maxActive)
	}
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not satisfied before timeout")
}

func TestFailoverWithoutDoubleRunAndCleanDeregistration(t *testing.T) {
	backend := registry.NewMemory() // 同时实现 Backend 与 Discovery
	elector, err := cluster.NewMemoryElector()
	if err != nil {
		t.Fatal(err)
	}
	tracker := &termTracker{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	deps := NodeDeps{Registry: backend, Elector: elector, Logger: logger, OnTerm: tracker.onTerm}

	baseCfg := NodeConfig{
		ServiceName:  "svc",
		ElectionName: "svc-leader",
		LeaseTTL:     800 * time.Millisecond,
		RenewEvery:   200 * time.Millisecond,
		DrainTimeout: 50 * time.Millisecond,
		TaskInterval: 30 * time.Millisecond,
	}
	cfgA := baseCfg
	cfgA.ID, cfgA.Addr = "node-a", "127.0.0.1:18001"
	cfgB := baseCfg
	cfgB.ID, cfgB.Addr = "node-b", "127.0.0.1:18002"

	ctxA, cancelA := context.WithCancel(context.Background())
	ctxB, cancelB := context.WithCancel(context.Background())
	errA := make(chan error, 1)
	errB := make(chan error, 1)

	go func() { errA <- runNode(ctxA, cfgA, deps) }()
	go func() { errB <- runNode(ctxB, cfgB, deps) }()

	// 1) 等其中一个节点抢到 leader（不预设谁一定先抢到，动态识别）。
	waitUntil(t, 5*time.Second, func() bool { return tracker.currentLeader() != "" })
	firstLeader := tracker.currentLeader()
	t.Logf("initial leader: %s", firstLeader)

	// 确认两个实例都已出现在注册中心（健康待命的非 leader 也在服务发现列表中）。
	waitUntil(t, 3*time.Second, func() bool {
		list, err := backend.List(context.Background(), "svc")
		return err == nil && len(list) == 2
	})

	// 每个节点的结果 channel 只会收到一次值：用闭包缓存结果，避免停第二个节点时重复读第一个节点的 channel。
	var (
		gotA, gotB       bool
		errAVal, errBVal error
	)
	waitNode := func(id string) error {
		t.Helper()
		if id == cfgA.ID {
			if !gotA {
				select {
				case errAVal = <-errA:
					gotA = true
				case <-time.After(5 * time.Second):
					t.Fatal("node A did not exit in time")
				}
			}
			return errAVal
		}
		if !gotB {
			select {
			case errBVal = <-errB:
				gotB = true
			case <-time.After(5 * time.Second):
				t.Fatal("node B did not exit in time")
			}
		}
		return errBVal
	}

	// 2) 让当前 leader 节点优雅下线（模拟滚动发布停机）：走 WithDrain(Deregister) → 任期退出 → 释放租约。
	if firstLeader == cfgA.ID {
		cancelA()
	} else {
		cancelB()
	}
	if err := waitNode(firstLeader); err != nil {
		t.Fatalf("first leader node graceful shutdown error: %v", err)
	}

	// 第一个 leader 已下线并从注册中心消失；剩余一个实例还在列表中。
	list, err := backend.List(context.Background(), "svc")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 {
		t.Fatalf("registry instances after first node drained = %d, want 1 (%+v)", len(list), list)
	}

	// 3) 剩余节点接管成为新 leader（且发生在新任期在前任期完全结束之后）。
	otherID := cfgB.ID
	if firstLeader == cfgB.ID {
		otherID = cfgA.ID
	}
	waitUntil(t, 8*time.Second, func() bool {
		cur := tracker.currentLeader()
		return cur == otherID && tracker.activeNow() == 1
	})

	// 4) 停掉剩余节点（两个都取消后分别等待各自最终结果）。
	cancelA()
	cancelB()
	if err := waitNode(cfgA.ID); err != nil {
		t.Fatalf("node A exit error: %v", err)
	}
	if err := waitNode(cfgB.ID); err != nil {
		t.Fatalf("node B exit error: %v", err)
	}

	// 最终：注册中心里两个节点都已注销；全程没有任何两个任期区间重叠（没有脑裂双跑）。
	finalList, err := backend.List(context.Background(), "svc")
	if err != nil {
		t.Fatal(err)
	}
	if len(finalList) != 0 {
		t.Fatalf("final registry instances = %+v, want empty", finalList)
	}
	tracker.checkNoOverlap(t)
}
