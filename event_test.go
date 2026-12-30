package igniti

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type ping struct{ N int }
type pong struct{ N int }
type eventCtxKey struct{}

func quietEmitter() *Emitter {
	em := NewEmitter()
	em.logger.Store(slog.New(slog.NewTextHandler(io.Discard, nil)))
	return em
}

func recordKind[T any](t *Topic[T], kinds *[]string) {
	t.Subscribe(func(_ context.Context, _ T) { *kinds = append(*kinds, t.Kind()) })
}

func TestTopicPublishIsSynchronousWhenIdle(t *testing.T) {
	em := NewEmitter()
	topic, err := NewTopic[ping](em, "test.ping")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	topic.Subscribe(func(_ context.Context, _ ping) { got = append(got, "first") })
	topic.Subscribe(func(_ context.Context, _ ping) { got = append(got, "second") })
	topic.Publish(context.Background(), ping{N: 1})
	if strings.Join(got, ",") != "first,second" {
		t.Fatalf("idle Publish must finish handlers before returning, got %v", got)
	}
}

func TestPublishPassesCtxAndStillDeliversWhenCanceled(t *testing.T) {
	em := quietEmitter()
	topic, err := NewTopic[ping](em, "test.ctx")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), eventCtxKey{}, "trace"))
	cancel()
	called := false
	topic.Subscribe(func(got context.Context, _ ping) {
		called = true
		if got != ctx {
			t.Error("handler must receive the exact ctx passed to Publish")
		}
		if v := got.Value(eventCtxKey{}); v != "trace" {
			t.Errorf("context value = %v, want trace", v)
		}
		if !errors.Is(got.Err(), context.Canceled) {
			t.Errorf("handler ctx err = %v, want context.Canceled", got.Err())
		}
	})
	topic.Publish(ctx, ping{})
	if !called {
		t.Fatal("canceled ctx must not suppress event delivery")
	}
}

func TestPublishInsideHandlerQueuesChainedEvents(t *testing.T) {
	em := quietEmitter()
	p, err := NewTopic[ping](em, "test.ping")
	if err != nil {
		t.Fatal(err)
	}
	q, err := NewTopic[pong](em, "test.pong")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	pongs := 0
	p.Subscribe(func(ctx context.Context, e ping) {
		before := pongs
		q.Publish(ctx, pong{N: e.N})
		if pongs != before {
			t.Errorf("chained event should be queued while handler is running")
		}
	})
	p.Subscribe(func(_ context.Context, _ ping) { got = append(got, "ping") })
	q.Subscribe(func(ctx context.Context, e pong) {
		pongs++
		got = append(got, "pong")
		if e.N < 2 {
			p.Publish(ctx, ping{N: e.N + 1})
		}
	})
	p.Publish(context.Background(), ping{N: 1})
	if want := "ping,pong,ping,pong"; strings.Join(got, ",") != want {
		t.Fatalf("got %v, want %s", got, want)
	}
}

func TestPublishWhileHandlerRunsReturnsAndPreservesCtx(t *testing.T) {
	em := quietEmitter()
	p, err := NewTopic[ping](em, "test.slow")
	if err != nil {
		t.Fatal(err)
	}
	q, err := NewTopic[pong](em, "test.queued")
	if err != nil {
		t.Fatal(err)
	}
	release, entered := make(chan struct{}), make(chan struct{})
	var got []string
	p.Subscribe(func(_ context.Context, _ ping) { close(entered); <-release; got = append(got, "slow") })
	qctx, cancelQ := context.WithCancel(context.WithValue(context.Background(), eventCtxKey{}, "queued"))
	q.Subscribe(func(ctx context.Context, _ pong) {
		if ctx != qctx {
			t.Error("queued handler got a different ctx")
		}
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Errorf("queued handler ctx err = %v, want canceled", ctx.Err())
		}
		got = append(got, "queued")
	})

	done := make(chan struct{})
	go func() { p.Publish(context.Background(), ping{}); close(done) }()
	<-entered
	qReturned := make(chan struct{})
	go func() { q.Publish(qctx, pong{}); close(qReturned) }()
	select {
	case <-qReturned:
	case <-time.After(time.Second):
		t.Fatal("Publish while another handler runs must enqueue and return")
	}
	cancelQ() // The queued handler still runs, but receives the publisher's now-canceled ctx.
	close(release)
	<-done
	em.settle()
	if strings.Join(got, ",") != "slow,queued" {
		t.Fatalf("got %v", got)
	}
}

func TestSubscribeDuringHandlerAffectsOnlyLaterPublishes(t *testing.T) {
	em := quietEmitter()
	p, err := NewTopic[ping](em, "test.ping")
	if err != nil {
		t.Fatal(err)
	}
	q, err := NewTopic[pong](em, "test.pong")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	p.Subscribe(func(ctx context.Context, _ ping) {
		q.Publish(ctx, pong{}) // no subscriber at publish time
		q.Subscribe(func(context.Context, pong) { got = append(got, "pong") })
	})
	p.Subscribe(func(context.Context, ping) { got = append(got, "ping") })
	p.Publish(context.Background(), ping{})
	q.Publish(context.Background(), pong{})
	if strings.Join(got, ",") != "ping,pong" {
		t.Fatalf("got %v", got)
	}
}

func TestHandlerPanicDoesNotStopDelivery(t *testing.T) {
	em := quietEmitter()
	p, err := NewTopic[ping](em, "test.panic")
	if err != nil {
		t.Fatal(err)
	}
	var got []int
	p.Subscribe(func(context.Context, ping) { panic("boom") })
	p.Subscribe(func(ctx context.Context, e ping) {
		got = append(got, e.N)
		if e.N == 1 {
			p.Publish(ctx, ping{N: 2})
		}
	})
	p.Publish(context.Background(), ping{N: 1})
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("panic should affect only the panicking handler; got %v", got)
	}
}

func TestGoexitReleasesDelivererAndLeavesQueueUsable(t *testing.T) {
	em := quietEmitter()
	g, err := NewTopic[int](em, "test.goexit")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	calls := 0
	first, goahead := make(chan struct{}), make(chan struct{})
	g.Subscribe(func(_ context.Context, n int) {
		if calls++; calls == 1 {
			close(first)
			<-goahead
			runtime.Goexit()
		}
		got = append(got, strconv.Itoa(n)+":h1")
	})
	g.Subscribe(func(_ context.Context, n int) { got = append(got, strconv.Itoa(n)+":h2") })

	stopped := make(chan struct{})
	go func() { defer close(stopped); g.Publish(context.Background(), 1) }()
	<-first
	g.Publish(context.Background(), 2)
	close(goahead)
	<-stopped // first delivery exits, leaving the queued event for the next publisher
	g.Publish(context.Background(), 3)
	if want := "2:h1,2:h2,3:h1,3:h2"; strings.Join(got, ",") != want {
		t.Fatalf("got %v, want %s", got, want)
	}
}

func TestConcurrentPublishDoesNotStrandQueueAtIdleTransition(t *testing.T) {
	const publishers = 16
	const eventsPerPublisher = 2_000

	em := quietEmitter()
	topic, err := NewTopic[int](em, "test.concurrent_idle")
	if err != nil {
		t.Fatal(err)
	}
	var delivered atomic.Int64
	topic.Subscribe(func(context.Context, int) { delivered.Add(1) })

	start := make(chan struct{})
	var wg sync.WaitGroup
	for publisher := 0; publisher < publishers; publisher++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			<-start
			for i := 0; i < eventsPerPublisher; i++ {
				topic.Publish(context.Background(), offset+i)
			}
		}(publisher * eventsPerPublisher)
	}
	close(start)
	wg.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for {
		em.mu.Lock()
		delivering, queued := em.delivering, len(em.queue)
		em.mu.Unlock()
		if !delivering {
			if queued != 0 {
				t.Fatalf("%d published event(s) stranded with no active deliverer", queued)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("emitter did not become idle after publishers returned")
		}
		runtime.Gosched()
	}
	if got, want := delivered.Load(), int64(publishers*eventsPerPublisher); got != want {
		t.Fatalf("delivered %d events, want %d", got, want)
	}
}

func TestTopicConstructorNilContextAndEmitterAdoption(t *testing.T) {
	var nilEmitter *Emitter
	if _, err := NewTopic[int](nilEmitter, "test.nil"); err == nil {
		t.Fatal("NewTopic(nil emitter) must return an error")
	}

	var nilTopic *Topic[int]
	nilTopic.Publish(context.Background(), 1)
	nilTopic.Subscribe(nil)

	em := NewEmitter()
	topic, err := NewTopic[int](em, "test.nilctx")
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Publish(nil ctx) must panic")
			}
		}()
		topic.Publish(nil, 1)
	}()

	if err := em.adopt(slog.Default()); err != nil {
		t.Fatalf("first adopt: %v", err)
	}
	if err := em.adopt(slog.Default()); err == nil || !strings.Contains(err.Error(), "already been used") {
		t.Fatalf("second adopt should fail, got %v", err)
	}
}

func TestFrameworkTopicsRejectExternalPublish(t *testing.T) {
	em := quietEmitter()
	called := false
	em.UnitUpInvoked().Subscribe(func(context.Context, UnitUpInvokedEvent) { called = true })
	defer func() {
		r := recover()
		if r == nil || !strings.Contains(r.(string), `"unit.up_invoked"`) {
			t.Fatalf("framework Topic.Publish should panic with topic name, got %v", r)
		}
		if called {
			t.Fatal("external publish must not call framework handler")
		}
	}()
	em.UnitUpInvoked().Publish(context.Background(), UnitUpInvokedEvent{Unit: "db"})
}

func TestTopicsAreIsolatedByEmitter(t *testing.T) {
	em1, em2 := quietEmitter(), quietEmitter()
	t1, err := NewTopic[ping](em1, "same.kind")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := NewTopic[ping](em2, "same.kind")
	if err != nil {
		t.Fatal(err)
	}
	var got1, got2 int
	t1.Subscribe(func(context.Context, ping) { got1++ })
	t2.Subscribe(func(context.Context, ping) { got2++ })
	t1.Publish(context.Background(), ping{})
	if got1 != 1 || got2 != 0 {
		t.Fatalf("emitter isolation failed: got1=%d got2=%d", got1, got2)
	}
	t2.Publish(context.Background(), ping{})
	if got1 != 1 || got2 != 1 {
		t.Fatalf("second emitter publish crossed scope: got1=%d got2=%d", got1, got2)
	}
}

func TestFrameworkTopicKindsLogsAndCustomTopics(t *testing.T) {
	var buf bytes.Buffer
	em := NewEmitter()
	em.logger.Store(slog.New(slog.NewTextHandler(&buf, nil)))
	var kinds []string
	recordKind(em.AppStarting(), &kinds)
	recordKind(em.UnitUpInvoking(), &kinds)
	recordKind(em.UnitUpInvoked(), &kinds)
	recordKind(em.AppDraining(), &kinds)
	recordKind(em.AppStopping(), &kinds)
	recordKind(em.UnitDownInvoking(), &kinds)
	recordKind(em.UnitDownInvoked(), &kinds)
	recordKind(em.AppClosing(), &kinds)
	recordKind(em.AppStopped(), &kinds)
	custom, err := NewTopic[ping](em, "test.custom")
	if err != nil {
		t.Fatal(err)
	}
	recordKind(custom, &kinds)

	var upInvoked UnitUpInvokedEvent
	em.UnitUpInvoked().Subscribe(func(_ context.Context, e UnitUpInvokedEvent) { upInvoked = e })
	ctx := context.Background()
	em.appStarting(ctx)
	em.unitUpInvoking(ctx, "db")
	em.unitUpInvoked(ctx, "db", nil)
	custom.Publish(ctx, ping{N: 7})
	em.appDraining(ctx)
	em.appStopping(ctx)
	em.unitDownInvoking(ctx, "db")
	em.unitDownInvoked(ctx, "db", errors.New("shutdown failed"))
	em.appClosing(ctx)
	em.appStopped(ctx, nil)

	want := []string{"app.starting", "unit.up_invoking", "unit.up_invoked", "test.custom", "app.draining", "app.stopping",
		"unit.down_invoking", "unit.down_invoked", "app.closing", "app.stopped"}
	if strings.Join(kinds, ",") != strings.Join(want, ",") {
		t.Fatalf("kinds=%v", kinds)
	}
	if upInvoked.Unit != "db" || upInvoked.Err != nil {
		t.Fatalf("typed payload = %+v", upInvoked)
	}
	logWant := []string{"app.starting", "unit.up_invoking", "unit.up_invoked", "app.draining", "app.stopping",
		"unit.down_invoking", "unit.down_invoked", "app.closing", "app.stopped"}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != len(logWant) {
		t.Fatalf("got %d lifecycle logs, want %d: %q", len(lines), len(logWant), buf.String())
	}
	for i, kind := range logWant {
		attr := "igniti.event=" + kind
		if !strings.HasSuffix(lines[i], attr) && !strings.Contains(lines[i], attr+" ") {
			t.Fatalf("line %d should contain %s: %q", i, attr, lines[i])
		}
	}
	if n := strings.Count(buf.String(), "level=ERROR"); n != 1 {
		t.Fatalf("expected one ERROR lifecycle log, got %d: %q", n, buf.String())
	}
}

func TestStressConcurrentPublishIsSerialAndOrdered(t *testing.T) {
	em := quietEmitter()
	topics := []*Topic[int]{}
	for _, kind := range []string{"test.a", "test.b", "test.c"} {
		topic, err := NewTopic[int](em, kind)
		if err != nil {
			t.Fatal(err)
		}
		topics = append(topics, topic)
	}
	var (
		active, overlaps, violations atomic.Int32
		delivered                    atomic.Int32
		mu                           sync.Mutex
		parentDone                   = map[int]bool{}
		arrival                      = map[[2]int][]int{}
	)
	for _, topic := range topics {
		topic.Subscribe(func(ctx context.Context, n int) {
			if active.Add(1) != 1 {
				overlaps.Add(1)
			}
			if n >= 1_000_000 {
				mu.Lock()
				ok := parentDone[n-1_000_000]
				mu.Unlock()
				if !ok {
					violations.Add(1)
				}
			} else if n%7 == 0 {
				topics[(n+1)%3].Publish(ctx, n+1_000_000)
			}
			active.Add(-1)
			delivered.Add(1)
		})
		topic.Subscribe(func(_ context.Context, n int) {
			if active.Add(1) != 1 {
				overlaps.Add(1)
			}
			if n < 1_000_000 {
				g, i := n/100_000, n%100_000
				mu.Lock()
				parentDone[n] = true
				arrival[[2]int{g, i % 3}] = append(arrival[[2]int{g, i % 3}], i)
				mu.Unlock()
			}
			active.Add(-1)
		})
	}
	const goroutines, perG = 8, 500
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range perG {
				topics[i%3].Publish(context.Background(), g*100_000+i)
			}
		}(g)
	}
	wg.Wait()
	em.settle()

	want := int32(goroutines * perG)
	for g := range goroutines {
		for i := range perG {
			if (g*100_000+i)%7 == 0 {
				want++
			}
		}
	}
	if overlaps.Load() != 0 || violations.Load() != 0 {
		t.Fatalf("overlapping handlers=%d, chained-before-parent=%d", overlaps.Load(), violations.Load())
	}
	if delivered.Load() != want {
		t.Fatalf("delivered %d events, want %d", delivered.Load(), want)
	}
	for key, seq := range arrival {
		for index, value := range seq {
			if value != index*3+key[1] {
				t.Fatalf("publisher %d topic %d out of order at %d: got %d", key[0], key[1], index, value)
			}
		}
	}
}
