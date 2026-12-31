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

func TestTopicHandlersRunInParallelAndPublishWaits(t *testing.T) {
	em := NewEmitter()
	topic, err := NewTopic[ping](em, "test.ping")
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	for range 2 {
		topic.Subscribe(func(context.Context, ping) {
			entered <- struct{}{}
			<-release
		})
	}
	published := make(chan struct{})
	go func() {
		topic.Publish(context.Background(), ping{N: 1})
		close(published)
	}()
	for range 2 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			close(release)
			<-published
			t.Fatal("handlers for one event should start concurrently")
		}
	}
	close(release)
	select {
	case <-published:
	case <-time.After(time.Second):
		t.Fatal("synchronous Publish should wait for all handlers")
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

func TestPublishInsideHandlerQueuesSameTopicEvent(t *testing.T) {
	em := quietEmitter()
	p, err := NewTopic[ping](em, "test.ping")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	p.Subscribe(func(ctx context.Context, e ping) {
		got = append(got, strconv.Itoa(e.N))
		if e.N < 3 {
			p.Publish(ctx, ping{N: e.N + 1})
		}
	})
	p.Publish(context.Background(), ping{N: 1})
	if want := "1,2,3"; strings.Join(got, ",") != want {
		t.Fatalf("got %v, want %s", got, want)
	}
}

func TestPublishOnDifferentTopicIsNotBlockedByRunningHandler(t *testing.T) {
	em := quietEmitter()
	p, err := NewTopic[ping](em, "test.slow")
	if err != nil {
		t.Fatal(err)
	}
	q, err := NewTopic[pong](em, "test.independent")
	if err != nil {
		t.Fatal(err)
	}
	release, entered := make(chan struct{}), make(chan struct{})
	p.Subscribe(func(context.Context, ping) { close(entered); <-release })
	qDelivered := make(chan struct{})
	q.Subscribe(func(context.Context, pong) { close(qDelivered) })

	slowDone := make(chan struct{})
	go func() { p.Publish(context.Background(), ping{}); close(slowDone) }()
	<-entered
	qDone := make(chan struct{})
	go func() { q.Publish(context.Background(), pong{}); close(qDone) }()
	select {
	case <-qDelivered:
	case <-time.After(time.Second):
		close(release)
		<-slowDone
		<-qDone
		t.Fatal("a running handler on another Topic must not delay delivery")
	}
	select {
	case <-qDone:
	case <-time.After(time.Second):
		close(release)
		<-slowDone
		t.Fatal("the independent Topic's synchronous Publish should finish")
	}
	close(release)
	<-slowDone
}

func TestAsyncTopicPublishesToWorkerInFIFOOrder(t *testing.T) {
	em := quietEmitter()
	topic, err := NewTopic[int](em, "test.async", WithAsyncDelivery())
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	handled := make(chan int, 2)
	topic.Subscribe(func(_ context.Context, n int) {
		if n == 1 {
			close(entered)
			<-release
		}
		handled <- n
	})

	firstPublishDone := make(chan struct{})
	go func() { topic.Publish(context.Background(), 1); close(firstPublishDone) }()
	select {
	case <-firstPublishDone:
	case <-time.After(time.Second):
		close(release)
		<-firstPublishDone
		t.Fatal("async Publish waited for its handler")
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("worker did not start the first event")
	}
	secondPublishDone := make(chan struct{})
	go func() { topic.Publish(context.Background(), 2); close(secondPublishDone) }()
	select {
	case <-secondPublishDone:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("async Publish waited while the Topic worker was busy")
	}
	close(release)
	for want := 1; want <= 2; want++ {
		select {
		case got := <-handled:
			if got != want {
				t.Fatalf("handled event = %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for event %d", want)
		}
	}
	topic.settle()
}

func TestEmitterSealSignalUnblocksAsyncHandlersBeforeSettling(t *testing.T) {
	em := quietEmitter()
	t.Cleanup(em.closeAndSettle)
	select {
	case <-em.Sealed():
		t.Fatal("new Emitter is already sealed")
	default:
	}
	topic, err := NewTopic[int](em, "test.async_shutdown", WithAsyncDelivery())
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	var handled atomic.Int64
	topic.Subscribe(func(context.Context, int) {
		close(entered)
		<-em.Sealed()
		handled.Add(1)
	})
	topic.Publish(context.Background(), 1)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("async handler did not start")
	}

	settled := make(chan struct{})
	go func() { em.closeAndSettle(); close(settled) }()
	select {
	case <-em.Sealed():
	case <-time.After(time.Second):
		t.Fatal("Emitter did not signal that it was sealed")
	}
	select {
	case <-settled:
	case <-time.After(time.Second):
		t.Fatal("Emitter did not settle after the async handler observed the seal")
	}

	topic.Publish(context.Background(), 2)
	if got := handled.Load(); got != 1 {
		t.Fatalf("event published after Emitter seal was delivered: handled=%d", got)
	}
}

func TestSubscribeAfterEmitterSealIsNoop(t *testing.T) {
	em := quietEmitter()
	topic, err := NewTopic[int](em, "test.sealed_subscribe")
	if err != nil {
		t.Fatal(err)
	}
	em.closeAndSettle()
	topic.Subscribe(func(context.Context, int) {})

	topic.mu.Lock()
	got := len(topic.subs)
	topic.mu.Unlock()
	if got != 0 {
		t.Fatalf("subscribers after Emitter seal = %d, want 0", got)
	}
}

func TestSubscribeDuringHandlerAffectsOnlyLaterPublishes(t *testing.T) {
	em := quietEmitter()
	p, err := NewTopic[ping](em, "test.ping")
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	p.Subscribe(func(context.Context, ping) {
		p.Subscribe(func(context.Context, ping) { calls.Add(1) })
	})
	p.Publish(context.Background(), ping{})
	if got := calls.Load(); got != 0 {
		t.Fatalf("new handler ran during the publish that registered it: %d", got)
	}
	p.Publish(context.Background(), ping{})
	if got := calls.Load(); got != 1 {
		t.Fatalf("new handler calls = %d, want 1", got)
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

func TestGoexitInHandlerDoesNotBlockOtherHandlersOrQueue(t *testing.T) {
	em := quietEmitter()
	g, err := NewTopic[int](em, "test.goexit")
	if err != nil {
		t.Fatal(err)
	}
	calls := atomic.Int64{}
	first, goahead := make(chan struct{}), make(chan struct{})
	observed := make(chan string, 8)
	g.Subscribe(func(_ context.Context, n int) {
		if calls.Add(1) == 1 {
			close(first)
			<-goahead
			runtime.Goexit()
		}
		observed <- strconv.Itoa(n) + ":h1"
	})
	g.Subscribe(func(_ context.Context, n int) { observed <- strconv.Itoa(n) + ":h2" })

	stopped := make(chan struct{})
	go func() { defer close(stopped); g.Publish(context.Background(), 1) }()
	<-first
	g.Publish(context.Background(), 2)
	close(goahead)
	<-stopped
	seen := map[string]bool{}
	for range 3 { // event 1's h1 exits; both event 2 handlers still run
		seen[<-observed] = true
	}
	for _, want := range []string{"1:h2", "2:h1", "2:h2"} {
		if !seen[want] {
			t.Fatalf("missing %q in handlers: %v", want, seen)
		}
	}
	g.Publish(context.Background(), 3)
	seen = map[string]bool{}
	for range 2 {
		seen[<-observed] = true
	}
	if !seen["3:h1"] || !seen["3:h2"] {
		t.Fatalf("Topic unusable after handler Goexit: %v", seen)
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
		topic.mu.Lock()
		delivering, queued := topic.delivering, len(topic.queue)
		topic.mu.Unlock()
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
	em.closeAndSettle()

	want := []string{"app.starting", "unit.up_invoking", "unit.up_invoked", "test.custom", "app.draining", "app.stopping",
		"unit.down_invoking", "unit.down_invoked", "app.closing"}
	if strings.Join(kinds, ",") != strings.Join(want, ",") {
		t.Fatalf("kinds=%v", kinds)
	}
	if upInvoked.Unit != "db" || upInvoked.Err != nil {
		t.Fatalf("typed payload = %+v", upInvoked)
	}
	logWant := []string{"app.starting", "unit.up_invoking", "unit.up_invoked", "app.draining", "app.stopping",
		"unit.down_invoking", "unit.down_invoked", "app.closing"}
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

func TestConcurrentPublishKeepsPerTopicFIFOAndDoesNotLoseEvents(t *testing.T) {
	em := quietEmitter()
	topics := []*Topic[int]{}
	for _, kind := range []string{"test.a", "test.b", "test.c"} {
		topic, err := NewTopic[int](em, kind)
		if err != nil {
			t.Fatal(err)
		}
		topics = append(topics, topic)
	}
	const goroutines, perG = 8, 500
	var mu sync.Mutex
	arrival := make(map[[2]int][]int)
	for _, topic := range topics {
		topic.Subscribe(func(_ context.Context, n int) {
			g, i := n/100_000, n%100_000
			mu.Lock()
			arrival[[2]int{g, i % 3}] = append(arrival[[2]int{g, i % 3}], i)
			mu.Unlock()
		})
	}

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

	for g := range goroutines {
		for topicIndex := range len(topics) {
			mu.Lock()
			seq := append([]int(nil), arrival[[2]int{g, topicIndex}]...)
			mu.Unlock()
			if wantLen := (perG + 2 - topicIndex) / 3; len(seq) != wantLen {
				t.Fatalf("publisher %d topic %d delivered %d events, want %d", g, topicIndex, len(seq), wantLen)
			}
			for index, got := range seq {
				want := topicIndex + index*3
				if got != want {
					t.Fatalf("publisher %d topic %d out of order at %d: got %d, want %d", g, topicIndex, index, got, want)
				}
			}
		}
	}
}
