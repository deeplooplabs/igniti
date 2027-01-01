package kafkastarter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	"github.com/deeplooplabs/orbit/contrib/messaging/kafka"
	"github.com/deeplooplabs/orbit/contrib/messaging/memory"
	"github.com/deeplooplabs/orbit/contrib/start"
)

// ---- 测试辅助 ----

// eventLog 按发生顺序记下假集群上的每个动作，测试据此断言打开、Ping 与关闭的先后。
type eventLog struct {
	mu     sync.Mutex
	events []string
	opened map[string]*fakeCluster // 按 brokers 键找到打开过的假集群
}

func (l *eventLog) add(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, fmt.Sprintf(format, args...))
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// index 返回第一个含 want 的事件的下标；没有返回 -1。
func (l *eventLog) index(want string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, e := range l.events {
		if strings.Contains(e, want) {
			return i
		}
	}
	return -1
}

// cluster 按 brokers 键取打开过的假集群。
func (l *eventLog) cluster(key string) *fakeCluster {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.opened[key]
}

func (l *eventLog) all() []*fakeCluster {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Collect(maps.Values(l.opened))
}

// fakeCluster 是测试用的假集群：不连 Kafka，收发走 contrib/messaging/memory 的进程内 broker。
// 建好之后、Build 之前可以给它制造故障（Ping 失败、建不出生产者）。
type fakeCluster struct {
	key         string
	log         *eventLog
	broker      *memory.Broker
	pingErr     error
	senderErr   error
	receiverErr error

	mu        sync.Mutex
	receivers []messaging.Receiver
}

func (c *fakeCluster) Ping(context.Context) error {
	c.log.add("ping %s", c.key)
	return c.pingErr
}

func (c *fakeCluster) NewSender(cfg kafka.ProducerConfig) (messaging.Sender, error) {
	c.log.add("sender %s %s", c.key, cfg.Topic)
	if c.senderErr != nil {
		return nil, c.senderErr
	}
	return &recordingSender{Sender: c.broker.NewSender(cfg.Topic), log: c.log, topic: cfg.Topic}, nil
}

func (c *fakeCluster) NewReceiver(cfg kafka.ConsumerConfig) (messaging.Receiver, error) {
	c.log.add("receiver %s %s/%s", c.key, cfg.Topic, cfg.Group)
	if c.receiverErr != nil {
		return nil, c.receiverErr
	}
	r := c.broker.NewReceiver(cfg.Topic, memory.ConsumerConfig{Group: cfg.Group})
	c.mu.Lock()
	c.receivers = append(c.receivers, r)
	c.mu.Unlock()
	return r, nil
}

func (c *fakeCluster) Close(ctx context.Context) error {
	c.log.add("close %s", c.key)
	return c.broker.Close(ctx)
}

// handles 返回这个集群上建过的消费者句柄。
func (c *fakeCluster) handles() []messaging.Receiver {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.receivers)
}

// recordingSender 在内存发送句柄外记一笔关闭：生产者先于集群连接关闭，靠它核对顺序。
type recordingSender struct {
	messaging.Sender
	log   *eventLog
	topic string
}

func (s *recordingSender) Close(ctx context.Context) error {
	s.log.add("sender close %s", s.topic)
	return s.Sender.Close(ctx)
}

// installFakeClusters 把 openCluster 换成假集群：之后 Build 打开的每个"集群"都不连 Kafka，
// 收发走各自的进程内 broker。tune 按 brokers 键给集群制造故障，在每个集群打开之前调用。
// 改的是包级变量，用它的测试不能并发。
func installFakeClusters(t *testing.T, tune func(key string, c *fakeCluster)) *eventLog {
	t.Helper()
	log := &eventLog{opened: map[string]*fakeCluster{}}
	prev := openCluster
	openCluster = func(cfg kafka.Config, _ *slog.Logger) (cluster, error) {
		c := &fakeCluster{key: clusterKey(cfg.Brokers), log: log}
		if tune != nil {
			tune(c.key, c)
		}
		b, err := memory.NewBroker()
		if err != nil {
			return nil, err
		}
		c.broker = b
		log.add("open %s", c.key)
		log.mu.Lock()
		log.opened[c.key] = c
		log.mu.Unlock()
		return c, nil
	}
	t.Cleanup(func() {
		// 测试半路失败时 Run / Abort 没跑到，这里兜底关掉内存 broker，不留后台 goroutine。
		for _, c := range log.all() {
			_ = c.broker.Close(context.Background())
		}
		openCluster = prev
	})
	return log
}

var (
	pair = []string{"b2:9092", "b1:9092"} // 归一化之后就是 key1
	key1 = "b1:9092,b2:9092"
)

// ordersEvents 是一组常用配置：orders 只生产，events 既生产又订阅，两个端点在同一个集群上
// （brokers 的书写顺序不同，也算同一个集群）。
func ordersEvents() Config {
	return Config{
		"events": {
			Config:   kafka.Config{Brokers: pair},
			Topic:    "prod-events",
			Producer: &kafka.ProducerConfig{},
			Consumer: &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "billing"}},
		},
		"orders": {
			Config:   kafka.Config{Brokers: []string{"b1:9092", "b2:9092"}},
			Topic:    "prod-orders",
			Producer: &kafka.ProducerConfig{},
		},
	}
}

// builtEvents 是 ordersEvents 在 Build 期间的动作：打开集群、Ping，再按逻辑名排序建生产者，最后建消费者。
var builtEvents = []string{
	"open " + key1,
	"ping " + key1,
	"sender " + key1 + " prod-events",
	"sender " + key1 + " prod-orders",
	"receiver " + key1 + " prod-events/billing",
}

// appConfig 是最小的应用配置：装配层按类型找配置段，start.Config 与 kafkastarter.Config 各占一个字段。
type appConfig struct {
	start.Config
	Kafka Config
}

// newBootstrap 建一个 Bootstrap：配置是 cfg，带上 opts，装配必须成功。
func newBootstrap(t *testing.T, ctx context.Context, cfg any, opts ...start.Option) *start.Bootstrap {
	t.Helper()
	boot, abort, err := start.New(ctx, cfg, append([]start.Option{start.WithWriter(io.Discard)}, opts...)...)
	if err != nil {
		t.Fatalf("start.New() = %v", err)
	}
	t.Cleanup(abort)
	return boot
}

// newFailing 建一个 Bootstrap 并要求装配失败，返回错误：New 自己会把已经建好的资源回滚完。
func newFailing(t *testing.T, ctx context.Context, cfg any, opts ...start.Option) error {
	t.Helper()
	_, _, err := start.New(ctx, cfg, append([]start.Option{start.WithWriter(io.Discard)}, opts...)...)
	if err == nil {
		t.Fatal("start.New() 成功了, want 报错")
	}
	return err
}

// customized 把带 opts 的 starter 声明出来。
func customized(opts ...Option) *start.Starter[Config, *Kafka] {
	return start.WithOptions(Starter, opts...)
}

// use 建一个 Bootstrap 并启用 Kafka starter（带上 opts），启用必须成功。
func use(t *testing.T, ctx context.Context, cfg Config, opts ...Option) (*start.Bootstrap, *Kafka) {
	t.Helper()
	boot := newBootstrap(t, ctx, appConfig{Kafka: cfg}, start.With(customized(opts...)))
	return boot, Starter.Get(boot)
}

// runAsync 在后台调 boot.Run（关掉信号处理），返回取结果的通道。
func runAsync(boot *start.Bootstrap) <-chan error {
	done := make(chan error, 1)
	go func() { done <- boot.Run(orbit.WithSignals()) }()
	return done
}

// waitRun 等 Run 返回。
func waitRun(t *testing.T, done <-chan error) error {
	t.Helper()
	return recv(t, done, "Run 返回")
}

// recv 等通道里的一个值，超时即失败。
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("等不到 %s", what)
		var zero T
		return zero
	}
}

// waitSubscribed 等 brokers 这个集群上有 n 个消费组订阅了物理 topic。
func waitSubscribed(t *testing.T, ctx context.Context, log *eventLog, brokers []string, topic string, n int) {
	t.Helper()
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := log.cluster(clusterKey(brokers)).broker.WaitSubscribed(wctx, topic, n); err != nil {
		t.Fatalf("等 %s 上的订阅: %v", topic, err)
	}
}

// waitUntil 轮询到 cond 为真，超时即失败。
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("等到超时：%s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func noop(context.Context, *messaging.Message) error { return nil }

// collector 返回把消息体送进通道的 handler。
func collector[T any](ch chan<- T) messaging.TypedHandler[T] {
	return func(_ context.Context, msg *messaging.TypedMessage[T]) error {
		ch <- msg.Payload
		return nil
	}
}

// errOf 取 (值, 错误) 里的错误。
func errOf(_ any, err error) error { return err }

// wantErr 断言 err 的文本就是 want。
func wantErr(t *testing.T, what, want string, err error) {
	t.Helper()
	if err == nil || err.Error() != want {
		t.Errorf("%s = %v\nwant %s", what, err, want)
	}
}

// assertPrefix 断言 events 以 want 开头。
func assertPrefix(t *testing.T, events, want []string) {
	t.Helper()
	if !slices.Equal(events[:min(len(events), len(want))], want) {
		t.Errorf("动作 = %v\nwant 以 %v 开头", events, want)
	}
}

// assertClosedInOrder 断言生产者们都在集群连接之前关闭。
func assertClosedInOrder(t *testing.T, log *eventLog, key string, senders ...string) {
	t.Helper()
	at := log.index("close " + key)
	if at < 0 {
		t.Errorf("集群 %s 没有被关闭；动作：%v", key, log.snapshot())
		return
	}
	for _, s := range senders {
		if i := log.index("sender close " + s); i < 0 || i > at {
			t.Errorf("生产者 %s 没有在集群 %s 之前关闭；动作：%v", s, key, log.snapshot())
		}
	}
}

// ---- 声明与配置段 ----

func TestStarter_Name(t *testing.T) {
	if got, want := Starter.Name(), "kafka"; got != want {
		t.Errorf("Name() = %q, want %q", got, want)
	}
}

// 配置段按类型找：放在 orbit.messaging.kafka 这一层，应用不必指出它在哪。
func TestKafka_SectionIsFoundByType(t *testing.T) {
	installFakeClusters(t, nil)
	cfg := struct {
		start.Config
		Orbit struct {
			Messaging struct {
				Kafka Config `yaml:"kafka"`
			} `yaml:"messaging"`
		} `yaml:"orbit"`
	}{}
	cfg.Orbit.Messaging.Kafka = ordersEvents()

	boot := newBootstrap(t, context.Background(), cfg, start.With(Starter))
	if got, want := Starter.Get(boot).Names(), []string{"events", "orders"}; !slices.Equal(got, want) {
		t.Errorf("Names() = %v, want %v", got, want)
	}
}

// 声明了 starter 却没给它留配置段：构造任何东西之前就报错，并说明该怎么加。
func TestKafka_SectionIsRequired(t *testing.T) {
	_, _, err := start.New(context.Background(), struct{ start.Config }{}, start.WithWriter(io.Discard), start.With(Starter))
	want := "start: kafka: config has no section of type kafkastarter.Config: add a field of that type to the config passed to start.New"
	if err == nil || err.Error() != want {
		t.Errorf("start.New() = %v\nwant %s", err, want)
	}
}

// ---- 正常路径 ----

// 一段都不写：Build 什么都不做。取用时报"没有配置"，而不是"没装配"。
func TestKafka_EmptySection(t *testing.T) {
	installFakeClusters(t, nil)
	for _, cfg := range []Config{nil, {}} {
		boot, k := use(t, context.Background(), cfg)
		if got := k.Names(); len(got) != 0 {
			t.Errorf("Names() = %v, want 空", got)
		}
		if k.Publishers() != nil {
			t.Errorf("Publishers() = %v, want nil", k.Publishers())
		}
		const want = `kafkastarter: topic "orders" is not configured (configured: none)`
		wantErr(t, "Publisher(orders)", want, errOf(k.Publisher("orders")))
		wantErr(t, "Subscribe(orders)", want, k.Subscribe("orders", noop))
		wantErr(t, "SubscribeTyped(orders)", want, SubscribeTyped(k, "orders", collector(make(chan orderEvent, 1))))
		if got := boot.Health().Report(context.Background()); len(got) != 0 {
			t.Errorf("健康检查项 = %v, want 没有端点时不登记", got)
		}
		if err := boot.Abort(); err != nil {
			t.Errorf("Abort() = %v", err)
		}
	}
}

// 只生产的进程：没有消费 unit，Run 报"一个 unit 都没有"；发布器与集群连接照常建、照常关。
func TestKafka_ProducerOnly(t *testing.T) {
	log := installFakeClusters(t, nil)
	cfg := Config{"orders": {Config: kafka.Config{Brokers: pair}, Topic: "prod-orders", Producer: &kafka.ProducerConfig{}}}
	boot, k := use(t, context.Background(), cfg)

	p, err := k.Publisher("orders")
	if err != nil {
		t.Fatalf("Publisher(orders) = %v", err)
	}
	if got, want := p.Topic().Physical(), "prod-orders"; got != want {
		t.Errorf("发布器的物理 topic = %q, want %q", got, want)
	}
	if k.Publishers() == nil {
		t.Errorf("Publishers() = nil, want 非 nil")
	}
	wantErr(t, "Publisher(nope)", `kafkastarter: topic "nope" is not configured (configured: orders)`, errOf(k.Publisher("nope")))
	wantErr(t, "Subscribe(orders)", `kafkastarter: topic "orders" has no consumer section`, k.Subscribe("orders", noop))

	if err := boot.Run(orbit.WithSignals()); !errors.Is(err, orbit.ErrNoUnits) {
		t.Errorf("Run() = %v, want %v", err, orbit.ErrNoUnits)
	}
	want := []string{"open " + key1, "ping " + key1, "sender " + key1 + " prod-orders"}
	assertPrefix(t, log.snapshot(), want)
	assertClosedInOrder(t, log, key1, "prod-orders")
}

type orderEvent struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`
}

// 发布出去的消息按逻辑名路由、经 JSON 编码，被另一端点的订阅按类型解出来；正常关停后 Run 返回 nil。
func TestKafka_RoundTrip(t *testing.T) {
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boot, k := use(t, ctx, ordersEvents())

	got := make(chan orderEvent, 3)
	if err := SubscribeTyped(k, "events", collector(got)); err != nil {
		t.Fatalf("SubscribeTyped() = %v", err)
	}
	done := runAsync(boot)
	waitSubscribed(t, ctx, log, pair, "prod-events", 1)

	publisher, err := k.Publisher("events")
	if err != nil {
		t.Fatalf("Publisher(events) = %v", err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if err := publisher.MarshalAndPublish(ctx, orderEvent{ID: id, Kind: "created"}, messaging.WithKey(id)); err != nil {
			t.Fatalf("MarshalAndPublish(%s) = %v", id, err)
		}
	}
	for _, want := range []string{"a", "b", "c"} {
		if got := recv(t, got, "一条消息").ID; got != want {
			t.Errorf("收到的消息 ID = %q, want %q", got, want)
		}
	}

	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	// 收尾：生产者们先关，集群连接最后关。
	events := log.snapshot()
	assertPrefix(t, events, builtEvents)
	if got, want := events[len(events)-1], "close "+key1; got != want {
		t.Errorf("最后一个动作 = %q, want %q；全部动作：%v", got, want, events)
	}
	assertClosedInOrder(t, log, key1, "prod-events", "prod-orders")
}

// Run 之前就回滚（Abort）：Build 建好的东西全部关掉，顺序与正常关停一致；
// 还没启动过的消费者由集群连接连带关闭。
func TestKafka_AbortClosesEverythingBuilt(t *testing.T) {
	log := installFakeClusters(t, nil)
	boot, k := use(t, context.Background(), ordersEvents())
	if err := SubscribeTyped(k, "events", collector(make(chan orderEvent, 1))); err != nil {
		t.Fatalf("SubscribeTyped() = %v", err)
	}
	if err := boot.Abort(); err != nil {
		t.Fatalf("Abort() = %v", err)
	}

	events := log.snapshot()
	assertPrefix(t, events, builtEvents)
	if len(events) != 8 {
		t.Fatalf("动作 = %d 个, want 8；全部动作：%v", len(events), events)
	}
	if got, want := events[len(events)-1], "close "+key1; got != want {
		t.Errorf("最后一个动作 = %q, want %q", got, want)
	}
	// 两个生产者的关闭顺序由发布器集合决定，这里只要求都在集群之前。
	if got, want := slices.Sorted(slices.Values(events[5:7])), []string{"sender close prod-events", "sender close prod-orders"}; !slices.Equal(got, want) {
		t.Errorf("关闭生产者 = %v, want %v", got, want)
	}
	for i, r := range log.cluster(key1).handles() {
		if _, _, err := r.Receive(context.Background()); !errors.Is(err, messaging.ErrClosed) {
			t.Errorf("Abort 之后消费者 %d 的 Receive() = %v, want %v", i, err, messaging.ErrClosed)
		}
	}
}

// brokers 不同的端点各归各的集群：按 brokers 排序逐个打开；收尾时全部生产者先关（发布器只有一个），
// 集群连接按打开的逆序关掉。
func TestKafka_MultipleClusters(t *testing.T) {
	log := installFakeClusters(t, nil)
	cfg := Config{
		"orders": {Config: kafka.Config{Brokers: other}, Topic: "prod-orders", Producer: &kafka.ProducerConfig{}},
		"events": {Config: kafka.Config{Brokers: pair}, Topic: "prod-events", Producer: &kafka.ProducerConfig{}},
	}
	boot, _ := use(t, context.Background(), cfg, WithoutPing())
	if err := boot.Abort(); err != nil {
		t.Fatalf("Abort() = %v", err)
	}
	events := log.snapshot()
	assertPrefix(t, events, []string{
		"open " + key1, "open other:9092",
		"sender " + key1 + " prod-events", "sender other:9092 prod-orders",
	})
	if got, want := slices.Sorted(slices.Values(events[4:6])), []string{"sender close prod-events", "sender close prod-orders"}; !slices.Equal(got, want) {
		t.Errorf("关闭生产者 = %v, want %v", got, want)
	}
	if got, want := events[6:], []string{"close other:9092", "close " + key1}; !slices.Equal(got, want) {
		t.Errorf("关闭集群 = %v, want 按打开的逆序 %v", got, want)
	}
}

// ---- 完整性与 Subscribe ----

// 配置成 consumer 的端点必须挂 handler：漏了一个，消费 unit 启动即失败，Run 报出缺的是谁。
func TestKafka_ConsumerWithoutHandlerFailsStartup(t *testing.T) {
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := ordersEvents()
	cfg["audit"] = Endpoint{
		Config:   kafka.Config{Brokers: pair},
		Topic:    "prod-audit",
		Consumer: &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "audit"}},
	}
	boot, k := use(t, ctx, cfg)
	if err := SubscribeTyped(k, "audit", collector(make(chan orderEvent, 1))); err != nil {
		t.Fatalf("SubscribeTyped() = %v", err)
	}

	err := waitRun(t, runAsync(boot))
	const want = "kafkastarter: 1 topic(s) are configured as consumers but have no handler: events; call Kafka.Subscribe before Run"
	if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "unit kafka") {
		t.Errorf("Run() = %v\nwant unit kafka 报：%s", err, want)
	}
	// 启动失败也会收尾。
	assertClosedInOrder(t, log, key1, "prod-events", "prod-orders")
}

// 一个 handler 都不挂时把缺的全部列出来。
func TestKafka_AllHandlersMissingAreListed(t *testing.T) {
	installFakeClusters(t, nil)
	cfg := ordersEvents()
	cfg["audit"] = Endpoint{
		Config:   kafka.Config{Brokers: pair},
		Topic:    "prod-audit",
		Consumer: &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "audit"}},
	}
	boot, _ := use(t, context.Background(), cfg)

	err := waitRun(t, runAsync(boot))
	const want = "kafkastarter: 2 topic(s) are configured as consumers but have no handler: audit, events; call Kafka.Subscribe before Run"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("Run() = %v\nwant 含：%s", err, want)
	}
}

// Subscribe 的每一类错误都带得上逻辑名，底层的哨兵错误（重复订阅）还能用 errors.Is 判断。
func TestKafka_SubscribeErrors(t *testing.T) {
	installFakeClusters(t, nil)
	_, k := use(t, context.Background(), ordersEvents())

	wantErr(t, "Subscribe(nope)", `kafkastarter: topic "nope" is not configured (configured: events, orders)`, k.Subscribe("nope", noop))
	wantErr(t, "Subscribe(orders)", `kafkastarter: topic "orders" has no consumer section`, k.Subscribe("orders", noop))
	wantErr(t, "nil handler", `kafkastarter: topic "events": messaging: handler must not be nil for topic "events"`, k.Subscribe("events", nil))

	if err := k.Subscribe("events", noop); err != nil {
		t.Fatalf("第一次 Subscribe(events) = %v", err)
	}
	err := k.Subscribe("events", noop)
	if !errors.Is(err, messaging.ErrDuplicateSubscription) || !strings.HasPrefix(err.Error(), `kafkastarter: topic "events": `) {
		t.Errorf("重复 Subscribe(events) = %v\nwant 包裹 messaging.ErrDuplicateSubscription", err)
	}
	// 失败的 Subscribe 不记账：events 挂上了就是挂上了。
	if missing := k.missingHandlers(); len(missing) != 0 {
		t.Errorf("missingHandlers() = %v, want 空", missing)
	}
}

// ordering: partition 要求驱动提供分区信息；内存驱动不提供，Subscribe 当场报错而不是悄悄降级。
func TestKafka_OrderingByPartitionNeedsPartitionedDriver(t *testing.T) {
	installFakeClusters(t, nil)
	cfg := ordersEvents()
	cfg["events"].Consumer.Ordering = "partition"
	_, k := use(t, context.Background(), cfg)

	err := k.Subscribe("events", noop)
	if err == nil || !strings.Contains(err.Error(), "requires a partitioned receiver") {
		t.Errorf("Subscribe(events) = %v\nwant 报出驱动不是分区接收器", err)
	}
}

// 产物还没经过 Build 时每个取用方法都报同一个错。
func TestKafka_BeforeBuild(t *testing.T) {
	k := newKafka(ordersEvents())
	const want = "kafkastarter: kafka is not built: take it from kafkastarter.Starter (Get) or Provide"
	wantErr(t, "Publisher", want, errOf(k.Publisher("events")))
	wantErr(t, "Subscribe", want, k.Subscribe("events", noop))
	wantErr(t, "SubscribeTyped", want, SubscribeTyped(k, "events", collector(make(chan orderEvent, 1))))
	if k.Publishers() != nil {
		t.Errorf("Publishers() = %v, want nil", k.Publishers())
	}
}

// ---- 启动期 Ping、健康检查与回滚 ----

// 打开集群只校验配置、不建连接：Build 时 Ping 一遍，排在建生产者、消费者之前。
func TestKafka_PingAtBuild(t *testing.T) {
	log := installFakeClusters(t, nil)
	boot, _ := use(t, context.Background(), ordersEvents())
	if err := boot.Abort(); err != nil {
		t.Fatalf("Abort() = %v", err)
	}
	assertPrefix(t, log.snapshot(), builtEvents)
}

// 连不上时报错归到 starter 名下，错误里认得出是哪个集群；已经打开的连接在 New 返回之前回滚。
func TestKafka_PingFailure(t *testing.T) {
	log := installFakeClusters(t, func(key string, c *fakeCluster) {
		if key == key1 {
			c.pingErr = errors.New("connection refused")
		}
	})
	err := newFailing(t, context.Background(), appConfig{Kafka: ordersEvents()}, start.With(Starter))
	wantErr(t, "start.New()", "start: kafka: kafkastarter: ping "+key1+": connection refused", err)
	// Ping 失败就不再往下建生产者、消费者。
	if got, want := log.snapshot(), []string{"open " + key1, "ping " + key1, "close " + key1}; !slices.Equal(got, want) {
		t.Errorf("动作 = %v, want %v", got, want)
	}
}

// Build 中途失败也不留半开的资源：建不出的那个端点报出错因，已经打开的集群在 New 返回之前关掉。
func TestKafka_BuildFailureRollsBack(t *testing.T) {
	log := installFakeClusters(t, func(_ string, c *fakeCluster) { c.senderErr = errors.New("topic not found") })
	err := newFailing(t, context.Background(), appConfig{Kafka: ordersEvents()}, start.With(Starter))
	wantErr(t, "start.New()", `start: kafka: kafkastarter: endpoint "events": topic not found`, err)
	if got, want := log.snapshot(), []string{"open " + key1, "ping " + key1, "sender " + key1 + " prod-events", "close " + key1}; !slices.Equal(got, want) {
		t.Errorf("动作 = %v, want %v", got, want)
	}
}

// 关掉启动期 Ping：Kafka 启动时不可达也能装配；健康检查照样登记，连通性交给就绪探针。
func TestKafka_WithoutPing(t *testing.T) {
	log := installFakeClusters(t, func(key string, c *fakeCluster) {
		if key == key1 {
			c.pingErr = errors.New("connection refused")
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boot, _ := use(t, ctx, ordersEvents(), WithoutPing())
	if got := log.index("ping "); got != -1 {
		t.Errorf("Build 期 Ping 了（动作 %d）：%v", got, log.snapshot())
	}

	want := "kafkastarter: ping " + key1 + ": connection refused"
	if got := boot.Health().Report(ctx)[checkName]; got == nil || got.Error() != want {
		t.Errorf("健康检查 %s = %v, want %s", checkName, got, want)
	}
}

// 健康检查只有一项，名叫 kafka：全部集群都通才通过，连不上的在报错里按 brokers 认出来。
func TestKafka_HealthCheck(t *testing.T) {
	log := installFakeClusters(t, func(key string, c *fakeCluster) {
		if key == "other:9092" {
			c.pingErr = errors.New("connection refused")
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := Config{
		"orders": {Config: kafka.Config{Brokers: other}, Topic: "prod-orders", Producer: &kafka.ProducerConfig{}},
		"events": {Config: kafka.Config{Brokers: pair}, Topic: "prod-events", Producer: &kafka.ProducerConfig{}},
	}
	boot, _ := use(t, ctx, cfg, WithoutPing())

	report := boot.Health().Report(ctx)
	if len(report) != 1 {
		t.Errorf("健康检查项 = %v, want 只有 %s", report, checkName)
	}
	want := "kafkastarter: ping other:9092: connection refused"
	if got := report[checkName]; got == nil || got.Error() != want {
		t.Errorf("健康检查 %s = %v, want %s", checkName, got, want)
	}

	// 集群恢复之后同一项检查通过。
	log.cluster("other:9092").pingErr = nil
	if got := boot.Health().Report(ctx)[checkName]; got != nil {
		t.Errorf("集群恢复后健康检查 %s = %v, want nil", checkName, got)
	}
}

// ---- 关停预算 ----

// orbit.shutdown_timeout 盖不住消费端的排空预算时 Build 告警，并给出数字；只告警，不改配置。
func TestKafka_ShutdownBudgetWarn(t *testing.T) {
	installFakeClusters(t, nil)
	const msg = `level=WARN msg="kafkastarter: shutdown budget is smaller than the consumer drain budget"`
	withInflight := func(d time.Duration) Config {
		c := ordersEvents()
		c["events"].Consumer.InflightTimeout = d
		return c
	}
	logsOf := func(t *testing.T, app appConfig) string {
		t.Helper()
		logs := &bytes.Buffer{}
		newBootstrap(t, context.Background(), app, start.WithWriter(logs), start.With(Starter))
		return logs.String()
	}

	t.Run("默认配置：10s 盖不住 30s + 10s", func(t *testing.T) {
		out := logsOf(t, appConfig{Kafka: withInflight(0)})
		for _, want := range []string{msg, "shutdown_timeout=10s", "inflight_timeout=30s", "receiver_close_timeout=10s", "need=40s"} {
			if !strings.Contains(out, want) {
				t.Errorf("日志 = %q\nwant 含 %s", out, want)
			}
		}
	})
	t.Run("预算刚好够：不告警", func(t *testing.T) {
		out := logsOf(t, appConfig{Config: start.Config{ShutdownTimeout: 22 * time.Second}, Kafka: withInflight(12 * time.Second)})
		if strings.Contains(out, "shutdown budget") {
			t.Errorf("日志 = %q, want 没有告警", out)
		}
	})
	t.Run("预算差一点：告警", func(t *testing.T) {
		out := logsOf(t, appConfig{Config: start.Config{ShutdownTimeout: 21 * time.Second}, Kafka: withInflight(12 * time.Second)})
		if !strings.Contains(out, msg) || !strings.Contains(out, "need=22s") {
			t.Errorf("日志 = %q, want 告警并给出 need=22s", out)
		}
	})
	t.Run("只生产不订阅：没有排空，不告警", func(t *testing.T) {
		cfg := Config{"orders": {Config: kafka.Config{Brokers: pair}, Topic: "prod-orders", Producer: &kafka.ProducerConfig{}}}
		if out := logsOf(t, appConfig{Kafka: cfg}); strings.Contains(out, "shutdown budget") {
			t.Errorf("日志 = %q, want 没有告警", out)
		}
	})
}

// ---- Wire provider ----

func TestProvide(t *testing.T) {
	installFakeClusters(t, nil)
	boot := newBootstrap(t, context.Background(), appConfig{Kafka: ordersEvents()})
	k, err := Provide(boot)
	if err != nil {
		t.Fatalf("Provide() = %v", err)
	}
	if got, want := k.Names(), []string{"events", "orders"}; !slices.Equal(got, want) {
		t.Errorf("Names() = %v, want %v", got, want)
	}
	// Provide 产出的就是 starter 的产物：Get 取到的是同一个，再 Provide 一遍还是它。
	if got := Starter.Get(boot); got != k {
		t.Errorf("Get(boot) = %p, want Provide 产出的 %p", got, k)
	}
	if again, err := Provide(boot); err != nil || again != k {
		t.Errorf("第二次 Provide() = %p, %v; want %p, nil", again, err, k)
	}
	// Publishers 投影产出的就是产物手里的发布器集合。
	if got := Publishers(boot); got != k.Publishers() {
		t.Errorf("Publishers(boot) = %p, want %p", got, k.Publishers())
	}
}

// 声明在 start.With 里的 starter 再经 Provide 取产物：不带定制，幂等，返回同一个。
func TestProvide_AfterDeclarationIsIdempotent(t *testing.T) {
	installFakeClusters(t, nil)
	boot := newBootstrap(t, context.Background(), appConfig{Kafka: ordersEvents()}, start.With(Starter))
	k, err := Provide(boot)
	if err != nil {
		t.Fatalf("Provide() = %v", err)
	}
	if got := Starter.Get(boot); got != k {
		t.Errorf("Provide() = %p, want 已启用的产物 %p", k, got)
	}
}

// 没有任何端点配 producer 时发布器集合是 nil：投影 provider 照样返回 nil，业务构造函数按它判断。
func TestPublishers_NilWithoutProducers(t *testing.T) {
	installFakeClusters(t, nil)
	cfg := Config{
		"events": {Config: kafka.Config{Brokers: pair}, Topic: "prod-events", Consumer: &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "billing"}}},
	}
	boot, k := use(t, context.Background(), cfg)
	if k.Publishers() != nil || Publishers(boot) != nil {
		t.Errorf("Publishers() = %v / %v, want 都是 nil", k.Publishers(), Publishers(boot))
	}
}

// Bootstrap 已经封口：Provide 报错、不产出。
func TestProvide_OnSealedBootstrap(t *testing.T) {
	boot := newBootstrap(t, context.Background(), appConfig{Kafka: ordersEvents()})
	if err := boot.Abort(); err != nil {
		t.Fatalf("Abort() = %v", err)
	}
	k, err := Provide(boot)
	if k != nil {
		t.Errorf("Provide() = %v, want nil", k)
	}
	if !errors.Is(err, start.ErrSealed) {
		t.Errorf("Provide() = %v, want 包裹 start.ErrSealed", err)
	}
}
