package outbox_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/_examples/production/internal/testutil"
	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
	"github.com/deeplooplabs/igniti/ignititest"
)

// start 是所有用例里假时钟的起点：relay 报告的时刻都相对它。
var start = time.Unix(0, 0)

// fakeStore 是 outbox.Store 的桩：按调用顺序记住 limit，把最早的一批事件交给 publish。
type fakeStore struct {
	mu     sync.Mutex
	left   int // 还没投出去的事件数
	limits []int
}

func (s *fakeStore) add(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.left += n
}

func (s *fakeStore) pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.left
}

func (s *fakeStore) limitsSeen() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.limits)
}

func (s *fakeStore) Dispatch(ctx context.Context, publish func(context.Context, outbox.Event) error, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.limits = append(s.limits, limit)
	n := min(s.left, limit)
	for range n {
		if err := publish(ctx, outbox.Event{Topic: "order.created"}); err != nil {
			return 0, err
		}
	}
	s.left -= n
	return n, nil
}

// fakePublisher 是 outbox.Publisher 的桩：记住投出的条数，前 failFirst 次投递失败。
type fakePublisher struct {
	mu        sync.Mutex
	failFirst int
	published int
	attempts  int
}

func (p *fakePublisher) Publish(context.Context, outbox.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.attempts++
	if p.attempts <= p.failFirst {
		return errors.New("broker is down")
	}
	p.published++
	return nil
}

func (p *fakePublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.published
}

// tick 是 relay 的一次报告：“这一批投完了，我去等下一个 tick”。at 是当时的假时间，wait 是它要等多久。
type tick struct {
	at   time.Time
	wait time.Duration
}

// tickClock 是时间端口 outbox.Clock 的测试实现，里面是假时钟：relay 每向时钟要一次“d 之后唤醒”，
// 就往 ticks 报告一次。测试由此知道 relay 已经投完上一批、正在等下一个 tick——不必 sleep，也不必反复试探。
// 这和 schedule、testing 示例里的“定时器已登记”同步点是同一个做法。
type tickClock struct {
	*clock.Fake
	ticks chan tick
}

var _ outbox.Clock = (*tickClock)(nil)

func (c *tickClock) After(d time.Duration) <-chan time.Time {
	// 先登记定时器再报告：测试收到报告后会立刻推进时钟，那时定时器必须已经在表里。
	ch := c.Fake.After(d)
	c.ticks <- tick{at: c.Fake.Now(), wait: d}
	return ch
}

// nextTick 等 relay 的下一次报告。relay 不再要下一个 tick（比如 Run 退出了）时让用例失败。
func (c *tickClock) nextTick(t *testing.T) tick {
	t.Helper()
	select {
	case tk := <-c.ticks:
		return tk
	case <-time.After(5 * time.Second):
		t.Fatal("relay never asked the clock for its next tick")
		return tick{}
	}
}

// startRelay 用假时钟启动 relay 并立即返回：时间只在测试推进假时钟时前进。
// 用例结束时取消 relay，并确认 Run 返回 nil。
func startRelay(t *testing.T, store outbox.Store, publish outbox.Publisher, cfg outbox.Config, logger *slog.Logger) *tickClock {
	t.Helper()
	clk := &tickClock{Fake: clock.NewFake(start), ticks: make(chan tick, 8)}
	relay, err := outbox.NewRelay(store, publish, cfg, clk, logger)
	if err != nil {
		t.Fatalf("NewRelay: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v, want nil after its context was cancelled", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Run did not return after its context was cancelled")
		}
	})
	return clk
}

// assertDispatched 核对 relay 迄今投出的事件数，以及每一轮传给 Store 的批量大小（一轮对应 limits 的一个元素）。
func assertDispatched(t *testing.T, store *fakeStore, pubs *fakePublisher, published int, limits ...int) {
	t.Helper()
	if got := pubs.count(); got != published {
		t.Errorf("published %d events so far, want %d", got, published)
	}
	if got := store.limitsSeen(); !slices.Equal(got, limits) {
		t.Errorf("Dispatch limits so far = %v, want one poll per element of %v", got, limits)
	}
}

func TestRunDispatchesOnStartThenOnEachInterval(t *testing.T) {
	var (
		store fakeStore
		pubs  fakePublisher
	)
	// 零值配置：间隔与批量都取默认值。
	store.add(1)
	clk := startRelay(t, &store, &pubs, outbox.Config{}, ignititest.Logger(t))

	// 启动时的第一遍投递不等时钟：假时钟一步都没走，事件已经投出。
	if got := clk.nextTick(t); !got.at.Equal(start) || got.wait != outbox.DefaultInterval {
		t.Fatalf("first poll reported at %s waiting %s, want at %s waiting the default %s",
			got.at.Sub(start), got.wait, start, outbox.DefaultInterval)
	}
	assertDispatched(t, &store, &pubs, 1, outbox.DefaultBatch)

	// 之后每隔一个间隔投一次。时钟分两步走满一个间隔：走满那一刻才投第二次，而且只投一次。
	store.add(2)
	clk.Advance(outbox.DefaultInterval / 2)
	clk.Advance(outbox.DefaultInterval / 2)
	if got := clk.nextTick(t); got.at.Sub(start) != outbox.DefaultInterval {
		t.Errorf("second poll at %s after start, want one interval (%s)", got.at.Sub(start), outbox.DefaultInterval)
	}
	assertDispatched(t, &store, &pubs, 3, outbox.DefaultBatch, outbox.DefaultBatch)
}

func TestRunUsesConfiguredIntervalAndBatch(t *testing.T) {
	var (
		store fakeStore
		pubs  fakePublisher
	)
	store.add(2)
	clk := startRelay(t, &store, &pubs, outbox.Config{Interval: time.Second, Batch: 7}, ignititest.Logger(t))

	// 间隔与批量都是配置的值，不是默认值。
	if got := clk.nextTick(t); got.wait != time.Second {
		t.Errorf("relay waits %s between polls, want the configured 1s", got.wait)
	}
	assertDispatched(t, &store, &pubs, 2, 7)

	// 间隔按假时钟计量：差 1ms 不投，满 1s 才投。
	store.add(1)
	clk.Advance(time.Second - time.Millisecond)
	clk.Advance(time.Millisecond)
	if got := clk.nextTick(t); got.at.Sub(start) != time.Second {
		t.Errorf("second poll at %s after start, want the full 1s", got.at.Sub(start))
	}
	assertDispatched(t, &store, &pubs, 3, 7, 7)
}

func TestRunKeepsGoingAfterFailedDispatch(t *testing.T) {
	var (
		store fakeStore
		pubs  = fakePublisher{failFirst: 1} // 第一条事件的第一次投递失败
		logs  = testutil.NewLogRecorder()
	)
	store.add(1)
	clk := startRelay(t, &store, &pubs, outbox.Config{}, logs.Logger())

	// 第一遍投递失败：只记一条 Warn，事件留在 Store 里。
	clk.nextTick(t)
	rec, ok := logs.Find(slog.LevelWarn, "outbox: relay failed")
	if !ok {
		t.Fatal("the failed dispatch was not logged as a warning")
	}
	if got, _ := testutil.Attr(rec, "error"); !strings.Contains(got.String(), "broker is down") {
		t.Errorf("warning error = %q, want the publisher's error", got)
	}
	if _, ok := logs.Find(slog.LevelInfo, "outbox: relayed events"); ok {
		t.Error("a failed dispatch was logged as relayed events")
	}
	if got := store.pending(); got != 1 {
		t.Errorf("store has %d events left after the failed dispatch, want 1", got)
	}

	// Run 没有退出：下一个 tick 重试，投出去了才记 Info。
	clk.Advance(outbox.DefaultInterval)
	clk.nextTick(t)
	assertDispatched(t, &store, &pubs, 1, outbox.DefaultBatch, outbox.DefaultBatch)
	if got := store.pending(); got != 0 {
		t.Errorf("store has %d events left after the retried dispatch, want 0", got)
	}
	rec, ok = logs.Find(slog.LevelInfo, "outbox: relayed events")
	if !ok {
		t.Fatal("the retried dispatch was not logged")
	}
	if n, _ := testutil.Attr(rec, "count"); n.Int64() != 1 {
		t.Errorf("relayed events count = %s, want 1", n)
	}
}

func TestNewRelayRejectsNegativeConfig(t *testing.T) {
	for name, cfg := range map[string]outbox.Config{
		"negative interval": {Interval: -time.Second},
		"negative batch":    {Batch: -1},
	} {
		if _, err := outbox.NewRelay(&fakeStore{}, &fakePublisher{}, cfg, clock.Real(), ignititest.Logger(t)); err == nil {
			t.Errorf("NewRelay with %s succeeded, want error", name)
		}
	}
}
