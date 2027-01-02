package kafkastart

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit/contrib/messaging"
	"github.com/deeplooplabs/orbit/contrib/messaging/kafka"
	"github.com/deeplooplabs/orbit/contrib/start"
)

// ---- 测试辅助 ----

// tapConfig 是观察线上消息用的配置：orders 只生产；tap 订阅同一个物理 topic，
// 用原生 handler 看线上的消息（不经类型化解码）。
func tapConfig() Config {
	return Config{
		"orders": {Config: kafka.Config{Brokers: pair}, Topic: "prod-orders", Producer: &kafka.ProducerConfig{}},
		"tap": {
			Config:   kafka.Config{Brokers: pair},
			Topic:    "prod-orders",
			Consumer: &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "tap"}},
		},
	}
}

// eventsWith 把 ordersEvents 里 events 的订阅块换成 sub（group 保持 billing）。
func eventsWith(sub *Subscription) Config {
	sub.Group = "billing"
	c := ordersEvents()
	events := c["events"]
	events.Consumer = sub
	c["events"] = events
	return c
}

// seen 是 handler 看到的一条消息的快照。
type seen struct {
	key     string
	payload string
	trace   string // 业务 header：发布中间件盖上的
	origin  string // dlq.original-destination
	failure string // dlq.error
}

func snap(msg *messaging.Message) seen {
	return seen{
		key:     msg.Key,
		payload: string(msg.Payload),
		trace:   msg.Header("trace"),
		origin:  msg.Header(messaging.HeaderOriginalDestination),
		failure: msg.Header(messaging.HeaderError),
	}
}

// subscribeEvents 给 events 挂上 handler。
func subscribeEvents(t *testing.T, k *Kafka, handler messaging.HandlerFunc, opts ...messaging.SubscribeOption) {
	t.Helper()
	if err := k.Subscribe("events", handler, opts...); err != nil {
		t.Fatalf("Subscribe(events) = %v", err)
	}
}

// publish 往逻辑 topic 发 n 条原生消息，Key 是 k0、k1……
func publish(t *testing.T, ctx context.Context, k *Kafka, logical string, n int) {
	t.Helper()
	p, err := k.Publisher(logical)
	if err != nil {
		t.Fatalf("Publisher(%s) = %v", logical, err)
	}
	for i := range n {
		msg := messaging.NewMessage(fmt.Appendf(nil, "%s-%d", logical, i), messaging.WithKey(fmt.Sprintf("k%d", i)))
		if err := p.Publish(ctx, msg); err != nil {
			t.Fatalf("Publish(%s) = %v", logical, err)
		}
	}
}

// publishOnce 跑完一遍：启用 starter（带上 opts）→ 给 tap 挂 handler → Run → 执行 publish → 等 tap
// 收到一条消息 → 关停。返回 tap 看到的消息与日志。
func publishOnce(t *testing.T, cfg Config, level string, opts ...Option) (seen, string) {
	t.Helper()
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logs := &bytes.Buffer{}
	app := appConfig{Config: start.Config{Logging: start.LoggingConfig{Level: level}}, Kafka: cfg}
	boot := newBootstrap(t, ctx, app, start.WithWriter(logs), start.Provide(New, start.Value(opts)))
	k := start.Resolve[*Kafka](boot)
	tap := make(chan seen, 4)
	if err := k.Subscribe("tap", func(_ context.Context, msg *messaging.Message) error {
		tap <- snap(msg)
		return nil
	}); err != nil {
		t.Fatalf("Subscribe(tap) = %v", err)
	}
	done := runAsync(boot)
	waitSubscribed(t, ctx, log, pair, "prod-orders", 1)
	publish(t, ctx, k, "orders", 1)
	got := recv(t, tap, "tap 收到消息")
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	return got, logs.String()
}

// ---- 选项 ----

// shoutMarshaler 把字符串消息体改成大写（发布侧）或小写（消费侧），用来证明两侧的编码器都换掉了。
type shoutMarshaler struct{ upper bool }

func (m shoutMarshaler) Marshal(v any) ([]byte, error) {
	s, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("shout: want string, got %T", v)
	}
	if m.upper {
		return []byte(strings.ToUpper(s)), nil
	}
	return []byte(s), nil
}

func (m shoutMarshaler) Unmarshal(data []byte, dst any) error {
	p, ok := dst.(*string)
	if !ok {
		return fmt.Errorf("shout: want *string, got %T", dst)
	}
	*p = strings.ToLower(string(data))
	return nil
}

// WithPublisherMarshaler 换掉发布侧的编码器，WithSubscriberMarshaler 换掉消费侧的解码器：
// 线上的字节是发布编码器写的，类型化 handler 拿到的是消费解码器解出来的。
func TestKafka_WithMarshalers(t *testing.T) {
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := ordersEvents()
	cfg["tap"] = Endpoint{
		Config:   kafka.Config{Brokers: pair},
		Topic:    "prod-events",
		Consumer: &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "tap"}},
	}
	boot, k := use(t, ctx, cfg, WithPublisherMarshaler(shoutMarshaler{upper: true}), WithSubscriberMarshaler(shoutMarshaler{}))
	got := make(chan string, 1)
	if err := SubscribeTyped(k, "events", collector(got)); err != nil {
		t.Fatalf("SubscribeTyped() = %v", err)
	}
	tap := make(chan seen, 1)
	if err := k.Subscribe("tap", func(_ context.Context, msg *messaging.Message) error {
		tap <- snap(msg)
		return nil
	}); err != nil {
		t.Fatalf("Subscribe(tap) = %v", err)
	}
	done := runAsync(boot)
	waitSubscribed(t, ctx, log, pair, "prod-events", 2)

	p, err := k.Publisher("events")
	if err != nil {
		t.Fatalf("Publisher(events) = %v", err)
	}
	if err := p.MarshalAndPublish(ctx, "Hello"); err != nil {
		t.Fatalf("MarshalAndPublish() = %v", err)
	}
	if got := recv(t, tap, "tap 收到消息").payload; got != "HELLO" {
		t.Errorf("线上的字节 = %q, want 发布编码器写的 HELLO", got)
	}
	if got := recv(t, got, "类型化 handler 收到消息"); got != "hello" {
		t.Errorf("类型化 handler 拿到 %q, want 消费解码器解出的 hello", got)
	}
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

// WithPublishMiddleware 给全部发布器接上中间件：订阅方收到的消息带着中间件盖上的 header。
func TestKafka_WithPublishMiddleware(t *testing.T) {
	stamp := func(next messaging.PublishFunc) messaging.PublishFunc {
		return func(ctx context.Context, msgs ...*messaging.Message) error {
			for _, m := range msgs {
				m.SetHeader("trace", "t-1")
			}
			return next(ctx, msgs...)
		}
	}
	got, _ := publishOnce(t, tapConfig(), "info", WithPublishMiddleware(stamp))
	if got.trace != "t-1" {
		t.Errorf("订阅方看到的 trace = %q, want t-1", got.trace)
	}
	got, _ = publishOnce(t, tapConfig(), "info")
	if got.trace != "" {
		t.Errorf("没接中间件时订阅方看到的 trace = %q, want 空", got.trace)
	}
}

// WithSubscribeMiddleware 给全部订阅接上中间件，排在 handler 外面：每条消息先过它再到 handler。
func TestKafka_WithSubscribeMiddleware(t *testing.T) {
	var passed atomic.Int32
	count := func(next messaging.HandlerFunc) messaging.HandlerFunc {
		return func(ctx context.Context, msg *messaging.Message) error {
			passed.Add(1)
			return next(ctx, msg)
		}
	}
	publishOnce(t, tapConfig(), "info", WithSubscribeMiddleware(count))
	if got := passed.Load(); got != 1 {
		t.Errorf("中间件过了 %d 次, want 1", got)
	}
}

// WithLogging 给每条订阅挂上 contrib/messaging 的日志中间件，日志器取装配层的；不开它就没有这两行。
func TestKafka_WithLogging(t *testing.T) {
	_, out := publishOnce(t, tapConfig(), "debug", WithLogging())
	for _, want := range []string{`level=DEBUG msg="messaging: handling message"`, `level=DEBUG msg="messaging: message handled"`} {
		if !strings.Contains(out, want) {
			t.Errorf("日志 = %q\nwant 含 %s", out, want)
		}
	}
	_, out = publishOnce(t, tapConfig(), "debug")
	if strings.Contains(out, "messaging: handling message") || strings.Contains(out, "messaging: message handled") {
		t.Errorf("没开 WithLogging 却有处理日志：%q", out)
	}
}

// WithErrorHandler 换掉处理失败时的默认动作：这里把失败吞掉，消息照常确认，订阅继续跑。
func TestKafka_WithErrorHandler(t *testing.T) {
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	failures := make(chan error, 4)
	var gotPubs atomic.Pointer[messaging.Publishers]
	boot, k := use(t, ctx, ordersEvents(), WithErrorHandler(func(pubs *messaging.Publishers) messaging.ErrorHandler {
		gotPubs.Store(pubs)
		return func(_ context.Context, _ *messaging.Message, err error) error {
			failures <- err
			return nil
		}
	}))
	subscribeEvents(t, k, func(context.Context, *messaging.Message) error { return errors.New("boom") })
	done := runAsync(boot)
	waitSubscribed(t, ctx, log, pair, "prod-events", 1)
	publish(t, ctx, k, "events", 2)
	for range 2 {
		if err := recv(t, failures, "一次处理失败"); err == nil || !strings.Contains(err.Error(), "boom") {
			t.Errorf("错误处理器收到的 err = %v, want 包含 boom", err)
		}
	}
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if got := gotPubs.Load(); got == nil || got != k.Publishers() {
		t.Errorf("WithErrorHandler 拿到的发布器 = %p, want %p", got, k.Publishers())
	}
}

// WithErrorIsolation 打开错误隔离：一条订阅失败只停它自己，其余订阅照常处理，Run 仍能正常关停。
func TestKafka_WithErrorIsolation(t *testing.T) {
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := ordersEvents()
	cfg["audit"] = Endpoint{
		Config:   kafka.Config{Brokers: pair},
		Topic:    "prod-audit",
		Producer: &kafka.ProducerConfig{},
		Consumer: &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "audit"}},
	}
	isolated := make(chan string, 4)
	boot, k := use(t, ctx, cfg, WithErrorIsolation(func(topic string, _ error) { isolated <- topic }))
	subscribeEvents(t, k, func(context.Context, *messaging.Message) error { return errors.New("boom") })
	good := make(chan string, 4)
	if err := k.Subscribe("audit", func(_ context.Context, msg *messaging.Message) error {
		good <- string(msg.Payload)
		return nil
	}); err != nil {
		t.Fatalf("Subscribe(audit) = %v", err)
	}
	done := runAsync(boot)
	waitSubscribed(t, ctx, log, pair, "prod-events", 1)
	waitSubscribed(t, ctx, log, pair, "prod-audit", 1)

	publish(t, ctx, k, "events", 1)
	publish(t, ctx, k, "audit", 1)
	if got := recv(t, isolated, "隔离回调"); got != "events" {
		t.Errorf("隔离回调报的 topic = %q, want events", got)
	}
	// events 停了之后 audit 还在：再发一条，照样收到。
	publish(t, ctx, k, "audit", 1)
	for range 2 {
		recv(t, good, "audit 的一条消息")
	}
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
}

// 两种"处理失败怎么办"不能同时定义；隔离回调和 Receiver 关闭预算的非法取值在 Build 时报错。
func TestKafka_InvalidOptions(t *testing.T) {
	installFakeClusters(t, nil)
	noopHandler := func(*messaging.Publishers) messaging.ErrorHandler { return nil }

	t.Run("WithErrorHandler 与 dead_letter 并用", func(t *testing.T) {
		cfg := ordersEvents()
		cfg["events"].Consumer.DeadLetter = "orders"
		err := newFailing(t, context.Background(), appConfig{Kafka: cfg},
			start.Provide(New, start.Value([]Option{WithErrorHandler(noopHandler)})))
		wantErr(t, "start.New()", `start: kafka/start.New: kafkastart: WithErrorHandler cannot be combined with dead_letter (set for "events"): keep one way to handle failures`, err)
	})
	t.Run("WithErrorIsolation(nil)", func(t *testing.T) {
		err := newFailing(t, context.Background(), appConfig{Kafka: ordersEvents()},
			start.Provide(New, start.Value([]Option{WithErrorIsolation(nil)})))
		wantErr(t, "start.New()", "start: kafka/start.New: kafkastart: messaging: error isolation requires a non-nil subscription error handler", err)
	})
	t.Run("WithReceiverCloseTimeout(-1s)", func(t *testing.T) {
		err := newFailing(t, context.Background(), appConfig{Kafka: ordersEvents()},
			start.Provide(New, start.Value([]Option{WithReceiverCloseTimeout(-time.Second)})))
		wantErr(t, "start.New()", "start: kafka/start.New: kafkastart: receiver close timeout must not be negative, got -1s", err)
	})
	t.Run("WithReceiverCloseTimeout(0)：不等待，合法", func(t *testing.T) {
		use(t, context.Background(), ordersEvents(), WithReceiverCloseTimeout(0))
	})
}

// ---- consumer 块的处理语义 ----

// consumer.retry 给这条订阅挂上重试中间件：一条消息最多尝试 attempts 次，用尽后订阅以失败退出。
func TestKafka_RetryFromConfig(t *testing.T) {
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boot, k := use(t, ctx, eventsWith(&Subscription{Retry: &RetryConfig{Attempts: 3}}))
	var calls atomic.Int32
	subscribeEvents(t, k, func(context.Context, *messaging.Message) error {
		calls.Add(1)
		return errors.New("boom")
	})
	done := runAsync(boot)
	waitSubscribed(t, ctx, log, pair, "prod-events", 1)
	publish(t, ctx, k, "events", 1)
	waitUntil(t, "三次尝试", func() bool { return calls.Load() >= 3 })

	cancel()
	// 没有死信、也没有自定义的错误处理器：重试用尽就是处理失败，订阅以失败退出。
	if err := waitRun(t, done); err == nil {
		t.Errorf("Run() = nil, want 订阅失败")
	}
	if got := calls.Load(); got != 3 {
		t.Errorf("handler 调了 %d 次, want 3", got)
	}
}

// consumer.dead_letter：处理失败的消息转投到另一个端点，原消息确认，订阅继续跑。
func TestKafka_DeadLetterFromConfig(t *testing.T) {
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := ordersEvents()
	cfg["events"].Consumer.DeadLetter = "orders"
	orders := cfg["orders"]
	orders.Consumer = &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "dlq"}}
	cfg["orders"] = orders
	boot, k := use(t, ctx, cfg)

	handled := make(chan string, 4)
	dead := make(chan seen, 4)
	subscribeEvents(t, k, func(_ context.Context, msg *messaging.Message) error {
		handled <- msg.Key
		if msg.Key == "bad" {
			return errors.New("boom")
		}
		return nil
	})
	if err := k.Subscribe("orders", func(_ context.Context, msg *messaging.Message) error {
		dead <- snap(msg)
		return nil
	}); err != nil {
		t.Fatalf("Subscribe(orders) = %v", err)
	}
	done := runAsync(boot)
	waitSubscribed(t, ctx, log, pair, "prod-events", 1)
	waitSubscribed(t, ctx, log, pair, "prod-orders", 1)

	p, err := k.Publisher("events")
	if err != nil {
		t.Fatalf("Publisher(events) = %v", err)
	}
	err = p.Publish(ctx,
		messaging.NewMessage([]byte("bad-1"), messaging.WithKey("bad"), messaging.WithHeader("trace", "t-1")),
		messaging.NewMessage([]byte("good-1"), messaging.WithKey("good")),
		messaging.NewMessage([]byte("bad-2"), messaging.WithKey("bad")))
	if err != nil {
		t.Fatalf("Publish() = %v", err)
	}
	// 坏消息的 handler 照样失败，好消息照常处理：三条都到了 handler，订阅没有停。
	var keys []string
	for range 3 {
		keys = append(keys, recv(t, handled, "events 的一条消息"))
	}
	if got, want := slices.Sorted(slices.Values(keys)), []string{"bad", "bad", "good"}; !slices.Equal(got, want) {
		t.Errorf("events 的 handler 处理了 %v, want %v", got, want)
	}
	// 两条坏消息进了死信：保留 Key、Payload 与原有的 header，标上原目的地与失败原因。
	var traces int
	for _, want := range []string{"bad-1", "bad-2"} {
		m := recv(t, dead, "一条死信")
		if m.origin != "events" || m.failure == "" || m.key != "bad" || m.payload != want {
			t.Errorf("死信 = %+v, want 来自 events、Key bad、Payload %s、带失败原因", m, want)
		}
		if m.trace == "t-1" {
			traces++
		}
	}
	if traces != 1 {
		t.Errorf("死信里原消息的 header trace=t-1 出现 %d 次, want 1", traces)
	}

	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
}

// consumer.concurrency 决定同时处理消息的 handler 数：这里四条消息必须在四个 handler 里同时在途。
func TestKafka_ConcurrencyFromConfig(t *testing.T) {
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boot, k := use(t, ctx, eventsWith(&Subscription{Concurrency: 4}))
	var inflight atomic.Int32
	allBusy := make(chan struct{})
	var once sync.Once
	subscribeEvents(t, k, func(context.Context, *messaging.Message) error {
		if inflight.Add(1) == 4 {
			once.Do(func() { close(allBusy) })
		}
		select {
		case <-allBusy:
			return nil
		case <-time.After(5 * time.Second): // 并发不够：凑不齐四个同时在途
			return errors.New("four handlers were never in flight at once")
		}
	})
	done := runAsync(boot)
	waitSubscribed(t, ctx, log, pair, "prod-events", 1)
	publish(t, ctx, k, "events", 4)

	recv(t, allBusy, "四个 handler 同时在途")
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

// consumer.ack_mode: manual 要求 handler 自己调 Message.Ack，没确认就算处理失败；
// 调 Subscribe 时传进来的选项排在配置推出的之后，可以把它改回去。
func TestKafka_AckModeFromConfig(t *testing.T) {
	run := func(t *testing.T, opts ...messaging.SubscribeOption) error {
		t.Helper()
		log := installFakeClusters(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		boot, k := use(t, ctx, eventsWith(&Subscription{AckMode: "manual"}))
		handled := make(chan struct{}, 1)
		subscribeEvents(t, k, func(context.Context, *messaging.Message) error {
			handled <- struct{}{}
			return nil
		}, opts...)
		done := runAsync(boot)
		waitSubscribed(t, ctx, log, pair, "prod-events", 1)
		publish(t, ctx, k, "events", 1)
		recv(t, handled, "handler 被调用")
		cancel()
		return waitRun(t, done)
	}
	t.Run("manual：没确认即失败", func(t *testing.T) {
		if err := run(t); !errors.Is(err, messaging.ErrNotAcknowledged) {
			t.Errorf("Run() = %v, want 包裹 %v", err, messaging.ErrNotAcknowledged)
		}
	})
	t.Run("调用方的选项盖过配置", func(t *testing.T) {
		if err := run(t, messaging.WithAckMode(messaging.AckAuto)); err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
	})
}

// consumer.inflight_timeout 是关停时等在途 handler 的窗口：handler 超过它还没结束，关停以超时报错。
func TestKafka_InflightTimeoutFromConfig(t *testing.T) {
	log := installFakeClusters(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boot, k := use(t, ctx, eventsWith(&Subscription{InflightTimeout: 300 * time.Millisecond}))
	started := make(chan struct{})
	var once sync.Once
	subscribeEvents(t, k, func(context.Context, *messaging.Message) error {
		once.Do(func() { close(started) })
		time.Sleep(800 * time.Millisecond) // 不理会 ctx：比排空窗口活得久的 handler
		return nil
	})
	done := runAsync(boot)
	waitSubscribed(t, ctx, log, pair, "prod-events", 1)
	publish(t, ctx, k, "events", 1)
	recv(t, started, "handler 开始处理")

	cancel()
	begin := time.Now()
	err := waitRun(t, done)
	if !errors.Is(err, messaging.ErrInflightTimeout) {
		t.Errorf("Run() = %v, want 包裹 %v", err, messaging.ErrInflightTimeout)
	}
	// 等了一个排空窗口（300ms）就报超时返回，不陪 handler 等到底（orbit.shutdown_timeout 是 10s）。
	if took := time.Since(begin); took > 3*time.Second {
		t.Errorf("关停花了 %s, want 只等一个排空窗口就返回", took)
	}
}

// ---- 驱动的校验与适配 ----

// producer / consumer 块里驱动参数的校验沿用 contrib/messaging/kafka：打开集群、建生产者、建消费者时
// 报错，错误归到端点名下（走真实驱动，这几步都不建连接）。
func TestKafka_DriverValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		want string
	}{
		{"连接配置", Config{"orders": {Config: kafka.Config{Brokers: []string{" "}}, Topic: "t", Producer: &kafka.ProducerConfig{}}},
			`start: kafka/start.New: kafkastart: endpoint "orders": kafka: brokers[0] is empty`},
		{"生产参数", Config{"orders": {Config: kafka.Config{Brokers: pair}, Topic: "t", Producer: &kafka.ProducerConfig{RequiredAcks: 5}}},
			`start: kafka/start.New: kafkastart: endpoint "orders": kafka: producer.required_acks must be -1 (all ISR) or 1 (leader), got 5`},
		{"消费参数", Config{"orders": {Config: kafka.Config{Brokers: pair}, Topic: "t", Consumer: &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g", StartOffset: "middle"}}}},
			`start: kafka/start.New: kafkastart: endpoint "orders": kafka: consumer.start_offset must be earliest or latest, got "middle"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := newFailing(t, context.Background(), appConfig{Kafka: tc.cfg}, start.Provide(New, start.Value([]Option{WithoutPing()})))
			wantErr(t, "start.New()", tc.want, err)
		})
	}
}

// 驱动建不出句柄时，适配层返回的是真正的 nil 接口：装进接口的类型化 nil 指针会在后面空指针崩溃。
func TestBrokerCluster_ReturnsNilInterfaceOnError(t *testing.T) {
	c, err := openBrokerCluster(kafka.Config{Brokers: pair}, slog.Default())
	if err != nil {
		t.Fatalf("openBrokerCluster() = %v", err)
	}
	b := c.(brokerCluster).b
	t.Cleanup(func() { _ = b.Close(context.Background()) })

	s, err := c.NewSender(kafka.ProducerConfig{RequiredAcks: 5})
	if err == nil || s != nil {
		t.Errorf("NewSender() = %v, %v; want nil, err", s, err)
	}
	r, err := c.NewReceiver(kafka.ConsumerConfig{Topic: "t"})
	if err == nil || r != nil {
		t.Errorf("NewReceiver() = %v, %v; want nil, err", r, err)
	}
}
