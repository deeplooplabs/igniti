package ordered_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/builtin/ordered"
)

type order struct {
	mu    sync.Mutex
	items []string
}

func (o *order) add(s string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.items = append(o.items, s)
}

func (o *order) snapshot() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]string, len(o.items))
	copy(out, o.items)
	return out
}

func (o *order) indexOf(s string) int {
	for i, v := range o.snapshot() {
		if v == s {
			return i
		}
	}
	return -1
}

// readyUnit 实现可选的 Ready 接口：runDelay 之后才宣告就绪。
type readyUnit struct {
	name     string
	o        *order
	ready    chan struct{}
	runDelay time.Duration
	runErr   error
	blocking bool
}

func newReadyUnit(o *order, name string, runDelay time.Duration) *readyUnit {
	return &readyUnit{name: name, o: o, ready: make(chan struct{}), runDelay: runDelay, blocking: true}
}

func (u *readyUnit) Run(ctx context.Context) error {
	u.o.add(u.name + ":run")
	if u.runDelay > 0 {
		time.Sleep(u.runDelay)
	}
	close(u.ready)
	if u.blocking {
		<-ctx.Done()
	}
	return u.runErr
}

func (u *readyUnit) Shutdown(ctx context.Context) error {
	u.o.add(u.name + ":shutdown")
	return nil
}

func (u *readyUnit) Ready() <-chan struct{} { return u.ready }

// plainUnit 不实现 Ready：视为"已调用 Run"。
type plainUnit struct {
	name     string
	o        *order
	blocking bool
}

func (u *plainUnit) Run(ctx context.Context) error {
	u.o.add(u.name + ":run")
	if u.blocking {
		<-ctx.Done()
	}
	return nil
}

func (u *plainUnit) Shutdown(ctx context.Context) error {
	u.o.add(u.name + ":shutdown")
	return nil
}

func TestGroup_SequentialStartAndReverseShutdown(t *testing.T) {
	var o order
	a := newReadyUnit(&o, "a", 30*time.Millisecond)
	b := newReadyUnit(&o, "b", 0)
	g := ordered.New("g", a, b)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- g.Run(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for o.indexOf("b:run") < 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if o.indexOf("b:run") < 0 {
		t.Fatal("b 未启动")
	}
	if o.indexOf("a:run") > o.indexOf("b:run") {
		t.Errorf("b 应在 a 之后启动，记录：%v", o.snapshot())
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if err := g.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}

	items := o.snapshot()
	if o.indexOf("b:shutdown") > o.indexOf("a:shutdown") {
		t.Errorf("应逆序 Shutdown，记录：%v", items)
	}
}

func TestGroup_PlainUnitStartsImmediately(t *testing.T) {
	var o order
	a := &plainUnit{name: "a", o: &o, blocking: true}
	b := newReadyUnit(&o, "b", 0)
	g := ordered.New("g", a, b)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- g.Run(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for o.indexOf("b:run") < 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if o.indexOf("a:run") < 0 || o.indexOf("b:run") < 0 {
		t.Errorf("两个 unit 都应启动，记录：%v", o.snapshot())
	}
}

func TestGroup_ChildFailurePropagates(t *testing.T) {
	sentinel := errors.New("boom")
	var o order

	// a 宣告就绪后立刻失败。注意：就绪与失败之间存在窗口，
	// b 可能已经启动 —— 所以这里不假设"b 一定没启动"，只断言错误传播与逆序 Shutdown。
	a := newReadyUnit(&o, "a", 0)
	a.blocking = false
	a.runErr = sentinel
	b := newReadyUnit(&o, "b", 0)
	b.blocking = false
	g := ordered.New("g", a, b)

	if err := g.Run(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("Run() = %v, want wrapped %v", err, sentinel)
	}
	if err := g.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}

	if o.indexOf("a:shutdown") < 0 {
		t.Errorf("已启动的 a 应被 Shutdown，记录：%v", o.snapshot())
	}
	if o.indexOf("b:run") >= 0 && o.indexOf("b:shutdown") < 0 {
		t.Errorf("已启动的 b 也应被 Shutdown，记录：%v", o.snapshot())
	}
	if ai, bi := o.indexOf("a:shutdown"), o.indexOf("b:shutdown"); ai >= 0 && bi >= 0 && bi > ai {
		t.Errorf("应逆序 Shutdown，记录：%v", o.snapshot())
	}
}

func TestGroup_AbortsStartupWhenChildFailsBeforeReady(t *testing.T) {
	sentinel := errors.New("boom")
	var o order

	// failing 实现了 Ready 但在宣告就绪之前就失败：select 命中 errCh 分支，
	// 不再启动后面的 b（b 会阻塞，所以这里必须真的不启动它）。
	failing := &failBeforeReadyUnit{name: "a", o: &o, ready: make(chan struct{}), err: sentinel}
	b := &plainUnit{name: "b", o: &o, blocking: true}
	g := ordered.New("g", failing, b)

	if err := g.Run(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("Run() = %v, want wrapped %v", err, sentinel)
	}
	if o.indexOf("b:run") >= 0 {
		t.Errorf("a 失败后不应再启动 b，记录：%v", o.snapshot())
	}
}

// failBeforeReadyUnit 实现了 Ready，但在关闭 ready 之前就返回错误。
type failBeforeReadyUnit struct {
	name  string
	o     *order
	ready chan struct{}
	err   error
}

func (u *failBeforeReadyUnit) Run(ctx context.Context) error {
	u.o.add(u.name + ":run")
	return u.err
}

func (u *failBeforeReadyUnit) Shutdown(ctx context.Context) error {
	u.o.add(u.name + ":shutdown")
	return nil
}

func (u *failBeforeReadyUnit) Ready() <-chan struct{} { return u.ready }

func TestGroup_Empty(t *testing.T) {
	if err := ordered.New("g").Run(context.Background()); err == nil {
		t.Fatal("空组的 Run() = nil, want error")
	}
}

// panickingUnit 的 Run 直接 panic：Group.Run 必须 recover 成错误返回，而不是崩掉测试进程。
type panickingUnit struct {
	o *order
}

func (u *panickingUnit) Run(ctx context.Context) error {
	u.o.add("p:run")
	panic("kaboom")
}

func (u *panickingUnit) Shutdown(ctx context.Context) error {
	u.o.add("p:shutdown")
	return nil
}

func TestGroup_ChildPanicBecomesErrorWithStack(t *testing.T) {
	var o order
	g := ordered.New("boom-group", &panickingUnit{o: &o})

	err := g.Run(context.Background())
	if err == nil {
		t.Fatal("子 unit panic 后 Run() = nil, want error")
	}
	if !strings.Contains(err.Error(), "kaboom") {
		t.Errorf("错误应包含 panic 值，实际 %q", err.Error())
	}
	if !strings.Contains(err.Error(), `group "boom-group": unit 0 panicked`) {
		t.Errorf("错误应包含 group 名与 unit 序号，实际 %q", err.Error())
	}
	if !strings.Contains(err.Error(), "goroutine") {
		t.Errorf("错误应包含 panic 堆栈，实际 %q", err.Error())
	}
}

func TestGroup_ShutdownIsIdempotent(t *testing.T) {
	var o order
	a := &plainUnit{name: "a", o: &o, blocking: true}
	b := &plainUnit{name: "b", o: &o, blocking: true}
	g := ordered.New("g", a, b)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- g.Run(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for o.indexOf("b:run") < 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}

	if err := g.Shutdown(context.Background()); err != nil {
		t.Fatalf("第一次 Shutdown() = %v", err)
	}
	if err := g.Shutdown(context.Background()); err != nil {
		t.Fatalf("第二次 Shutdown() = %v, want nil", err)
	}

	items := o.snapshot()
	if n := strings.Count(strings.Join(items, ","), "a:shutdown"); n != 1 {
		t.Errorf("a 被 Shutdown %d 次, want 恰好 1 次，记录：%v", n, items)
	}
	if n := strings.Count(strings.Join(items, ","), "b:shutdown"); n != 1 {
		t.Errorf("b 被 Shutdown %d 次, want 恰好 1 次，记录：%v", n, items)
	}
}
