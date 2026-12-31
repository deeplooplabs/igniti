package consumer_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/_examples/production/application/orderapp"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
	"github.com/deeplooplabs/igniti/_examples/production/infrastructure/ordermem"
	"github.com/deeplooplabs/igniti/_examples/production/interfaces/consumer"
	"github.com/deeplooplabs/igniti/_examples/production/internal/testutil"
	"github.com/deeplooplabs/igniti/contrib/messaging"
	"github.com/deeplooplabs/igniti/contrib/messaging/memory"
	"github.com/deeplooplabs/igniti/ignititest"
)

const (
	ordersPhysical     = "orders-v1"
	deadLetterPhysical = "orders-dlt-v1"
)

// topic 是消息驱动上的一个逻辑 topic 与它背后的物理 topic。
type topic struct {
	logical  string
	physical string
}

var (
	ordersTopic     = topic{order.CreatedEventName, ordersPhysical}
	deadLetterTopic = topic{consumer.DeadLetterTopic, deadLetterPhysical}
)

// wire 把进程内消息驱动接成 consumer.New 要的两个句柄表：每个逻辑 topic 一个发送端与一个接收端。
// withoutDeadLetterReceiver 为 true 时不建死信端点的接收端，用来测装配失败的收尾。
func wire(t *testing.T, broker *memory.Broker, withoutDeadLetterReceiver bool) (*messaging.Publishers, map[messaging.TopicMapping]messaging.Receiver) {
	t.Helper()
	topics := []topic{ordersTopic}
	if !withoutDeadLetterReceiver {
		topics = append(topics, deadLetterTopic)
	}
	senders := make(map[messaging.TopicMapping]messaging.Sender, len(topics))
	receivers := make(map[messaging.TopicMapping]messaging.Receiver, len(topics))
	for _, tp := range topics {
		mapping := messaging.NewTopicMapping(tp.logical, tp.physical)
		senders[mapping] = broker.NewSender(tp.physical)
		receivers[mapping] = broker.NewReceiver(tp.physical, memory.ConsumerConfig{Group: "group-of-" + tp.logical})
	}
	pubs, err := messaging.NewPublishers(senders)
	if err != nil {
		t.Fatalf("NewPublishers: %v", err)
	}
	return pubs, receivers
}

func newBroker(t *testing.T) *memory.Broker {
	t.Helper()
	broker, err := memory.NewBroker()
	if err != nil {
		t.Fatalf("memory.NewBroker: %v", err)
	}
	t.Cleanup(func() { _ = broker.Close(context.Background()) })
	return broker
}

// consumerHarness 是接在进程内消息驱动上的订阅运行时，加上往它的另一头下单的一个服务。
type consumerHarness struct {
	pubs     *messaging.Publishers
	orders   *orderapp.Service
	logs     *testutil.LogRecorder
	stopUp   context.CancelFunc
	upDone   chan error
	stopOnce sync.Once
	claimed  atomic.Bool // 测试自己停过：收尾不再要求 Up 返回 nil
	upErr    error
}

// halt 取消 Up 的 ctx 并等它返回，结果记在 upErr 上；只有第一次调用真的去停。
func (h *consumerHarness) halt() {
	h.stopOnce.Do(func() {
		h.stopUp()
		select {
		case h.upErr = <-h.upDone:
		case <-time.After(10 * time.Second):
			h.upErr = errors.New("Up did not return after its context was cancelled")
		}
	})
}

// stop 照 igniti.Run 停掉一个 unit 的方式停掉运行时，返回 Up 的错误（重复调用返回同一个结果）。
// 调过它之后，收尾不再要求 Up 返回 nil——返回值由测试自己断言。
func (h *consumerHarness) stop() error {
	h.claimed.Store(true)
	h.halt()
	return h.upErr
}

// start 用内存仓储起一套订阅运行时，并把 Up 跑在后台。
func start(t *testing.T, cfg consumer.Config) *consumerHarness {
	t.Helper()
	return startWith(t, cfg, ordermem.New())
}

// startWith 用给定的仓储起一套订阅运行时：仓储是 order.Repository 端口，
// 换一个实现就能控制用例在存储上的行为。
func startWith(t *testing.T, cfg consumer.Config, repo order.Repository) *consumerHarness {
	t.Helper()
	pubs, receivers := wire(t, newBroker(t), false)
	h := &consumerHarness{pubs: pubs, orders: orderapp.NewService(repo), logs: testutil.NewLogRecorder()}

	subs, cleanup, err := consumer.New(cfg, receivers, pubs, h.orders, h.logs.Logger())
	if err != nil {
		t.Fatalf("consumer.New: %v", err)
	}

	upCtx, stopUp := context.WithCancel(context.Background())
	h.stopUp = stopUp
	h.upDone = make(chan error, 1)
	go func() { h.upDone <- subs.Up(upCtx) }()

	// t.Cleanup 是 LIFO，所以按执行顺序倒着登记。收尾照 igniti.Run 关停的顺序走：
	// 停掉 Up（取消它的 ctx）→ closers 关 Publishers → Wire 的 cleanup 再 Down 一次（已停，no-op）。
	t.Cleanup(cleanup)
	t.Cleanup(func() {
		if err := pubs.Close(context.Background()); err != nil {
			t.Errorf("Publishers.Close after the runtime stopped: %v", err)
		}
	})
	t.Cleanup(func() {
		h.halt()
		if err := h.upErr; err != nil && !h.claimed.Load() {
			t.Errorf("Up returned %v, want nil after a normal stop", err)
		}
	})
	return h
}

func (h *consumerHarness) createOrder(t *testing.T) *order.Order {
	t.Helper()
	o, err := h.orders.CreateOrder(context.Background(), 4200)
	if err != nil {
		t.Fatalf("CreateOrder: %v", err)
	}
	return o
}

// publish 发一条 order.created 事件，消息键是订单 ID——线上就是这么发的。
func (h *consumerHarness) publish(t *testing.T, ev order.Created) {
	t.Helper()
	h.publishEvent(t, ev, messaging.WithKey(ev.OrderID))
}

// publishWithoutKey 发一条不带消息键的 order.created 事件。
func (h *consumerHarness) publishWithoutKey(t *testing.T, ev order.Created) {
	t.Helper()
	h.publishEvent(t, ev)
}

func (h *consumerHarness) publishEvent(t *testing.T, ev order.Created, opts ...messaging.MessageOption) {
	t.Helper()
	pub, ok := h.pubs.Get(order.CreatedEventName)
	if !ok {
		t.Fatalf("no publisher for %q", order.CreatedEventName)
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal %s event: %v", order.CreatedEventName, err)
	}
	if err := pub.Publish(context.Background(), messaging.NewMessage(payload, opts...)); err != nil {
		t.Fatalf("publish %s event: %v", order.CreatedEventName, err)
	}
}

func (h *consumerHarness) status(orderID string) order.Status {
	o, err := h.orders.GetOrder(context.Background(), orderID)
	if err != nil {
		return ""
	}
	return o.Status()
}

// confirmations 数出某张订单被确认了几次。
func (h *consumerHarness) confirmations(orderID string) int {
	n := 0
	for _, rec := range h.logs.Records() {
		if v, ok := testutil.Attr(rec, "order_id"); ok && v.String() == orderID {
			n++
		}
	}
	return n
}

func TestCreatedEventConfirmsOrder(t *testing.T) {
	h := start(t, consumer.Config{RetryAttempts: 2, RetryDelay: time.Millisecond, Concurrency: 4})
	o := h.createOrder(t)

	h.publish(t, order.Created{OrderID: o.ID(), Amount: o.Amount()})
	testutil.WaitFor(t, 10*time.Second, "the order to be confirmed by its order.created event", func() bool {
		return h.confirmations(o.ID()) == 1
	})
	if got := h.status(o.ID()); got != order.StatusConfirmed {
		t.Errorf("status after consuming order.created = %q, want confirmed", got)
	}

	// 投递语义是 at-least-once：同一事件再来一次，订阅照常处理，订单状态不变。
	h.publish(t, order.Created{OrderID: o.ID(), Amount: o.Amount()})
	testutil.WaitFor(t, 10*time.Second, "the duplicate event to be consumed too", func() bool {
		return h.confirmations(o.ID()) == 2
	})
	if got := h.status(o.ID()); got != order.StatusConfirmed {
		t.Errorf("status after a duplicate order.created = %q, want still confirmed", got)
	}
}

// barrierRepo 的 Find 要等到同时有 want 个处理进来才放行，用来证明处理是并发的：
// 串行处理时第一个处理永远等不到同伴。
type barrierRepo struct {
	order.Repository
	want     int
	inFlight atomic.Int32
	full     chan struct{} // 第 want 个处理进来时关闭：所有等待的处理由此放行
	once     sync.Once
	release  chan struct{} // 用例失败时由测试关闭：放走卡住的处理，收尾不必等排空窗口
}

func (r *barrierRepo) Find(ctx context.Context, id string) (*order.Order, error) {
	if int(r.inFlight.Add(1)) == r.want {
		r.once.Do(func() { close(r.full) })
	}
	defer r.inFlight.Add(-1)
	select {
	case <-r.full:
	case <-r.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return r.Repository.Find(ctx, id)
}

// Concurrency 个处理槽是真并行的：三个事件各卡在仓储里等同伴，凑齐三个才一起放行。
//
// 事件不带消息键：OrderByKey 下无键消息轮询落槽，前三个事件必然落在三个不同的槽上。
// 带键消息按哈希落槽，可能挤在同一个槽里（那个槽的处理又卡着），构造不出确定性的用例。
func TestEventsAreHandledByConcurrentWorkers(t *testing.T) {
	const concurrent = 3
	repo := &barrierRepo{
		Repository: ordermem.New(),
		want:       concurrent,
		full:       make(chan struct{}),
		release:    make(chan struct{}),
	}
	h := startWith(t, consumer.Config{Concurrency: 8}, repo)

	const n = 24
	ids := make([]string, 0, n)
	for range n {
		o := h.createOrder(t)
		ids = append(ids, o.ID())
		h.publishWithoutKey(t, order.Created{OrderID: o.ID(), Amount: o.Amount()})
	}

	select {
	case <-repo.full:
	case <-time.After(10 * time.Second):
		close(repo.release)
		t.Fatalf("only %d event(s) were being handled at once, want %d: the workers run one at a time",
			repo.inFlight.Load(), concurrent)
	}

	// 放行之后全部事件处理完，每张订单都被确认。
	allConfirmed := func() bool {
		for _, id := range ids {
			if h.status(id) != order.StatusConfirmed {
				return false
			}
		}
		return true
	}
	testutil.WaitFor(t, 10*time.Second, "every order to be confirmed", allConfirmed)
}

func TestExhaustedRetriesSendTheMessageToTheDeadLetterTopic(t *testing.T) {
	h := start(t, consumer.Config{RetryAttempts: 3, RetryDelay: time.Millisecond})

	// 订单不存在：每次尝试都失败。重试耗尽后消息进死信 topic——订阅既不停摆，也不悄悄确认它。
	const missing = "no-such-order"
	h.publish(t, order.Created{OrderID: missing, Amount: 1})
	testutil.WaitFor(t, 10*time.Second, "the poison message to reach the dead letter topic", func() bool {
		_, ok := h.logs.Find(slog.LevelWarn, "dead letter received")
		return ok
	})
	rec, _ := h.logs.Find(slog.LevelWarn, "dead letter received")
	if got := attr(t, rec, "key"); got != missing {
		t.Errorf("dead letter key = %q, want %q", got, missing)
	}
	if got := attr(t, rec, "origin"); got != order.CreatedEventName {
		t.Errorf("dead letter origin = %q, want %q", got, order.CreatedEventName)
	}
	if got := attr(t, rec, "error"); !strings.Contains(got, "not found") {
		t.Errorf("dead letter error = %q, want the handler's error", got)
	}

	// 死信之后订阅照常工作。
	o := h.createOrder(t)
	h.publish(t, order.Created{OrderID: o.ID(), Amount: o.Amount()})
	testutil.WaitFor(t, 10*time.Second, "an order published after a dead letter to be confirmed", func() bool {
		return h.status(o.ID()) == order.StatusConfirmed
	})
}

// blockingRepo 的 Find 会一直等下去，直到它的 ctx 被取消：用来把一条消息的处理卡在仓储里。
type blockingRepo struct {
	order.Repository
	entered chan struct{} // 每次 Find 被调用时发一个信号（容量 1，不阻塞）
}

func (r *blockingRepo) Find(ctx context.Context, id string) (*order.Order, error) {
	select {
	case r.entered <- struct{}{}:
	default:
	}
	<-ctx.Done() // 排空窗口到期之前一直在处理
	return nil, ctx.Err()
}

// 关停时在途处理只有 InflightTimeout 这么长的排空窗口：到期即被取消。这次取消是真实发生的收尾失败，
// Up 如实上报（messaging.ErrInflightTimeout，igniti.Run 的返回值看得见）；被取消的消息不确认、不进死信，
// 留给后端重投。
func TestDrainWindowBoundsStuckHandlers(t *testing.T) {
	const window = 200 * time.Millisecond
	repo := &blockingRepo{Repository: ordermem.New(), entered: make(chan struct{}, 1)}
	h := startWith(t, consumer.Config{InflightTimeout: window, RetryAttempts: 3}, repo)

	h.publish(t, order.Created{OrderID: "stuck", Amount: 1})
	select {
	case <-repo.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the event was never handled")
	}

	// 窗口是配置的那个：Up 在远小于 messaging 默认排空窗口（30s）的时间内带着 ErrInflightTimeout 返回。
	begin := time.Now()
	err := h.stop()
	if !errors.Is(err, messaging.ErrInflightTimeout) {
		t.Fatalf("Up returned %v, want messaging.ErrInflightTimeout", err)
	}
	if elapsed := time.Since(begin); elapsed > 5*time.Second {
		t.Errorf("Up returned after %s, want about the %s drain window", elapsed, window)
	}
	if _, dead := h.logs.Find(slog.LevelWarn, "dead letter received"); dead {
		t.Error("a message cancelled by the drain window was sent to the dead letter topic")
	}
}

func TestNewRejectsInvalidSetup(t *testing.T) {
	tests := map[string]struct {
		withoutDeadLetterReceiver bool
		cfg                       consumer.Config
		wantText                  string
	}{
		"negative concurrency": {
			cfg:      consumer.Config{Concurrency: -1},
			wantText: "consumer: subscribe " + order.CreatedEventName,
		},
		"negative drain window": {
			cfg:      consumer.Config{InflightTimeout: -time.Second},
			wantText: "consumer: subscribe " + order.CreatedEventName,
		},
		"no receiver for the dead letter topic": {
			withoutDeadLetterReceiver: true,
			wantText:                  "consumer: subscribe " + consumer.DeadLetterTopic,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			pubs, receivers := wire(t, newBroker(t), tt.withoutDeadLetterReceiver)
			ordersReceiver := receivers[messaging.NewTopicMapping(ordersTopic.logical, ordersTopic.physical)]

			subs, cleanup, err := consumer.New(tt.cfg, receivers, pubs, orderapp.NewService(ordermem.New()), ignititest.Logger(t))
			if subs != nil || cleanup != nil {
				t.Error("consumer.New returned a runtime and a cleanup on failure, want nil")
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantText) {
				t.Errorf("consumer.New error = %v, want it to contain %q", err, tt.wantText)
			}
			// 装配失败不留半开的消费会话：接管过的 Receiver 已经被关闭。
			if !receiverIsClosed(t, ordersReceiver) {
				t.Error("the order.created receiver is still open after consumer.New failed")
			}
		})
	}
}

// receiverIsClosed 判断一个还没启动过的 Receiver 是否已经被关闭。
func receiverIsClosed(t *testing.T, recv messaging.Receiver) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	msgs, _, err := recv.Receive(ctx)
	if err != nil {
		return true
	}
	select {
	case _, ok := <-msgs: // 已关闭的消息通道：读到零值且 ok 为 false
		return !ok
	case <-ctx.Done():
		return false // 通道还开着：一直在等消息
	}
}

func attr(t *testing.T, rec slog.Record, key string) string {
	t.Helper()
	v, ok := testutil.Attr(rec, key)
	if !ok {
		t.Errorf("log %q has no %q attribute", rec.Message, key)
	}
	return v.String()
}
