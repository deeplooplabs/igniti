package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/messaging"
	segkafka "github.com/segmentio/kafka-go"
)

// 编译期接口满足断言
var (
	_ writerAPI = (*segkafka.Writer)(nil)
	_ readerAPI = (*segkafka.Reader)(nil)
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func baseConfig() Config {
	return Config{Brokers: []string{"127.0.0.1:9092"}}
}

// newTestDriver 构造一个**不连真实 broker** 的驱动：writer 与 topic 就绪探测都被替换，
// 因此这些单测在任何机器上都是 hermetic 的（此前单测会真的去拨 127.0.0.1:9092）。
func newTestDriver(t *testing.T, cfg Config) *Driver {
	t.Helper()
	d, err := New(cfg, WithLogger(discardLogger()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	d.writer = &fakeWriter{}
	d.waitTopic = func(ctx context.Context, topic string) error { return nil }
	t.Cleanup(func() { _ = d.Close(context.Background()) })
	return d
}

func TestConfigValidationAndDefaults(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("空 Brokers 应报错")
	}
	if _, err := New(Config{Brokers: []string{"ok"}, Producer: ProducerConfig{RequiredAcks: 3}}); err == nil {
		t.Fatal("非法 RequiredAcks 应报错")
	}
	if _, err := New(Config{Brokers: []string{"ok"}, Producer: ProducerConfig{Compression: "brotli"}}); err == nil {
		t.Fatal("非法压缩算法应报错")
	}
	if _, err := New(Config{Brokers: []string{"ok"}, Consumer: ConsumerConfig{StartOffset: "middle"}}); err == nil {
		t.Fatal("非法 StartOffset 应报错")
	}
	if _, err := New(Config{Brokers: []string{"ok"}, SASL: &SASLConfig{Mechanism: "SCRAM-SHA-256"}}); err == nil {
		t.Fatal("缺 username 的 SASL 应报错")
	}
	if _, err := New(Config{Brokers: []string{"ok"}, SASL: &SASLConfig{Mechanism: "PLAIN", Username: "u", Password: "p"}}); err != nil {
		t.Fatalf("合法 PLAIN 配置不应报错: %v", err)
	}
	if _, err := New(Config{Brokers: []string{"ok"}, TLS: &TLSConfig{Enabled: true, CAFile: "non-existent-ca.pem"}}); err == nil {
		t.Fatal("不存在的 CA 文件应在 New 时同步报错")
	}

	// 消费者参数自洽性：kafka-go 的 NewReader 对这些非法组合直接 panic，必须在构造期拦下
	if _, err := New(Config{Brokers: []string{"ok"}, Consumer: ConsumerConfig{MinBytes: 20 << 20, MaxBytes: 10 << 20}}); err == nil {
		t.Fatal("min_bytes > max_bytes 应在 New 时报错（否则 kafka-go NewReader 会 panic 崩进程）")
	}
	if _, err := New(Config{Brokers: []string{"ok"}, Consumer: ConsumerConfig{
		SessionTimeout: 5 * time.Second, HeartbeatInterval: 5 * time.Second,
	}}); err == nil {
		t.Fatal("heartbeat_interval >= session_timeout 应报错")
	}
	if _, err := New(Config{Brokers: []string{"ok"}, Consumer: ConsumerConfig{
		SessionTimeout: 20 * time.Second, RebalanceTimeout: 10 * time.Second,
	}}); err == nil {
		t.Fatal("rebalance_timeout < session_timeout 应报错")
	}

	orig := baseConfig()
	orig.Producer.Compression = "gzip"
	d, err := New(orig, WithLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())
	if orig.Producer.RequiredAcks != 0 || orig.Consumer.StartOffset != "" {
		t.Fatal("normalized 不应修改调用方传入的原 struct")
	}
	if d.cfg.Producer.RequiredAcks != -1 || d.cfg.Consumer.StartOffset != "earliest" || d.cfg.Consumer.CommitTimeout <= 0 {
		t.Fatalf("默认值补齐不符合预期: %+v", d.cfg)
	}
	if d.cfg.Consumer.TopicReadyTimeout != 30*time.Second || d.cfg.Consumer.MaxConsecutiveFailures != 10 {
		t.Fatalf("消费侧新默认值不符合预期: %+v", d.cfg.Consumer)
	}
	if d.cfg.Consumer.AllowAutoTopicCreation == nil || !*d.cfg.Consumer.AllowAutoTopicCreation {
		t.Fatal("消费侧 AllowAutoTopicCreation 默认应跟随 producer（true）")
	}

	f, _ := os.CreateTemp(t.TempDir(), "bad-ca-*.pem")
	_, _ = f.WriteString("not a pem")
	_ = f.Close()
	if _, err := New(Config{Brokers: []string{"ok"}, TLS: &TLSConfig{Enabled: true, CAFile: f.Name()}}); err == nil {
		t.Fatal("无效 PEM CA 文件应报错")
	}
}

type fakeWriter struct {
	mu      sync.Mutex
	batches [][]segkafka.Message
	err     error
	closed  atomic.Int32
}

func (w *fakeWriter) WriteMessages(ctx context.Context, msgs ...segkafka.Message) error {
	if w.err != nil {
		return w.err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	cp := append([]segkafka.Message(nil), msgs...)
	w.batches = append(w.batches, cp)
	return nil
}

func (w *fakeWriter) Close() error {
	w.closed.Add(1)
	return nil
}

// fakeReader：errs 优先于 items 依次返回；items 取空后阻塞直到 ctx 取消。
type fakeReader struct {
	mu     sync.Mutex
	items  []segkafka.Message
	errs   []error
	events []string

	committed []int64
	commitErr error
	closed    atomic.Int32
}

func (r *fakeReader) FetchMessage(ctx context.Context) (segkafka.Message, error) {
	r.mu.Lock()
	if len(r.errs) > 0 {
		err := r.errs[0]
		r.errs = r.errs[1:]
		r.mu.Unlock()
		return segkafka.Message{}, err
	}
	if len(r.items) > 0 {
		m := r.items[0]
		r.items = r.items[1:]
		r.events = append(r.events, fmt.Sprintf("fetch:%d", m.Offset))
		r.mu.Unlock()
		return m, nil
	}
	r.mu.Unlock()
	<-ctx.Done()
	return segkafka.Message{}, ctx.Err()
}

func (r *fakeReader) CommitMessages(ctx context.Context, msgs ...segkafka.Message) error {
	if r.commitErr != nil {
		return r.commitErr
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range msgs {
		r.committed = append(r.committed, m.Offset)
		r.events = append(r.events, fmt.Sprintf("commit:%d", m.Offset))
	}
	return nil
}

func (r *fakeReader) Close() error {
	r.closed.Add(1)
	return nil
}

func (r *fakeReader) snapshot() (events []string, committed []int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...), append([]int64(nil), r.committed...)
}

func TestPublish_ConvertsFieldsAndCopiesPayload(t *testing.T) {
	d := newTestDriver(t, baseConfig())
	fw := d.writer.(*fakeWriter)

	payload := []byte("hello")
	ts := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	err := d.Publish(context.Background(), "phys_topic", messaging.RawEvent{
		ID: "id-123", Key: "k1", Payload: payload, Timestamp: ts,
		Headers: map[string]string{"h1": "v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	payload[0] = 'X'

	if len(fw.batches) != 1 || len(fw.batches[0]) != 1 {
		t.Fatalf("fake writer 收到批次异常: %+v", fw.batches)
	}
	m := fw.batches[0][0]
	if m.Topic != "phys_topic" || string(m.Key) != "k1" || string(m.Value) != "hello" || !m.Time.Equal(ts) {
		t.Fatalf("消息字段转换错误: %+v", m)
	}
	foundID := false
	for _, h := range m.Headers {
		if h.Key == messaging.HeaderID && string(h.Value) == "id-123" {
			foundID = true
		}
	}
	if !foundID {
		t.Fatal("缺少 x-ignite-id header")
	}

	// 无 key 必须传 nil（而不是空切片）：空非 nil key 会被哈希到固定分区，造成热分区
	fw.batches = nil
	if err := d.Publish(context.Background(), "phys_topic", messaging.RawEvent{Payload: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if fw.batches[0][0].Key != nil {
		t.Fatalf("无 key 消息的 Key 应为 nil，实际 %q", fw.batches[0][0].Key)
	}

	fw.batches = nil
	if err := d.Publish(context.Background(), "phys_topic"); err != nil || len(fw.batches) != 0 {
		t.Fatal("空事件发布应为 no-op")
	}
	_ = d.Close(context.Background())
	if err := d.Publish(context.Background(), "phys_topic", messaging.RawEvent{Payload: []byte("x")}); !errors.Is(err, messaging.ErrClosed) {
		t.Fatalf("关闭后 Publish 应返回 ErrClosed，实际 %v", err)
	}
}

func TestConsume_StrictSerialAndStopsOnUnackedMessage(t *testing.T) {
	d := newTestDriver(t, baseConfig())

	fr := &fakeReader{
		items: []segkafka.Message{
			{Topic: "pt", Partition: 0, Offset: 10, Key: []byte("a"), Value: []byte("v0")},
			{Topic: "pt", Partition: 0, Offset: 11, Key: []byte("b"), Value: []byte("v1")},
			{Topic: "pt", Partition: 0, Offset: 12, Key: []byte("c"), Value: []byte("v2")},
		},
	}
	d.newReader = func(topic, group string) (readerAPI, error) { return fr, nil }

	record := func(s string) {
		fr.mu.Lock()
		fr.events = append(fr.events, s)
		fr.mu.Unlock()
	}

	done := make(chan error, 1)
	go func() {
		done <- d.Consume(context.Background(), messaging.ConsumeRequest{Topic: "pt", Group: "g", Members: 1},
			func(c context.Context, ev messaging.RawEvent) bool {
				key := string(ev.Key)
				record("deliver:start:" + key)
				if key == "a" {
					time.Sleep(20 * time.Millisecond)
				}
				record("deliver:end:" + key)
				return key != "b" // offset 11 不可确认
			})
	}()

	select {
	case err := <-done:
		if !errors.Is(err, messaging.ErrUnacknowledged) {
			t.Fatalf("未确认消息后 Consume 应返回 ErrUnacknowledged，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("未确认消息后 Consume 应立刻返回错误，而不是继续拉取/提交")
	}

	events, committed := fr.snapshot()
	wantEvents := []string{
		"fetch:10", "deliver:start:a", "deliver:end:a", "commit:10",
		"fetch:11", "deliver:start:b", "deliver:end:b",
	}
	if len(events) != len(wantEvents) {
		t.Fatalf("事件序列长度不符：got %v\nwant %v", events, wantEvents)
	}
	for i := range wantEvents {
		if events[i] != wantEvents[i] {
			t.Fatalf("第 %d 步顺序不符：got %v\nwant %v", i, events, wantEvents)
		}
	}
	// 核心断言：绝不能出现 fetch:12 / commit:12 —— 提交 12 会连带提交未确认的 11，造成静默丢消息
	if len(committed) != 1 || committed[0] != 10 {
		t.Fatalf("提交位移 = %v, want [10]（未确认的 11 之后不得再提交任何位移）", committed)
	}
}

func TestConsume_AllAckedCommitsEveryMessageInOrder(t *testing.T) {
	d := newTestDriver(t, baseConfig())

	fr := &fakeReader{items: []segkafka.Message{
		{Topic: "pt", Partition: 0, Offset: 1},
		{Topic: "pt", Partition: 0, Offset: 2},
		{Topic: "pt", Partition: 0, Offset: 3},
	}}
	d.newReader = func(topic, group string) (readerAPI, error) { return fr, nil }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- d.Consume(ctx, messaging.ConsumeRequest{Topic: "pt", Group: "g", Members: 1},
			func(c context.Context, ev messaging.RawEvent) bool { return true })
	}()

	waitUntilKafka(t, 2*time.Second, "3 条全部提交", func() bool {
		_, committed := fr.snapshot()
		return len(committed) == 3
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("取消 ctx 后 Consume 应返回 nil，实际 %v", err)
	}
	_, committed := fr.snapshot()
	for i, want := range []int64{1, 2, 3} {
		if committed[i] != want {
			t.Fatalf("提交序列 = %v, want [1 2 3]", committed)
		}
	}
}

func TestConsume_TransientFetchErrorRetriesSameReader(t *testing.T) {
	d := newTestDriver(t, baseConfig())

	var built atomic.Int32
	fr := &fakeReader{
		errs:  []error{errors.New("leader not available")},
		items: []segkafka.Message{{Topic: "pt", Partition: 0, Offset: 1, Value: []byte("ok")}},
	}
	d.newReader = func(topic, group string) (readerAPI, error) {
		built.Add(1)
		return fr, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = d.Consume(ctx, messaging.ConsumeRequest{Topic: "pt", Group: "g", Members: 1},
			func(c context.Context, ev messaging.RawEvent) bool { return true })
	}()

	waitUntilKafka(t, 2*time.Second, "瞬时错误后原 Reader 重试成功", func() bool {
		_, committed := fr.snapshot()
		return len(committed) == 1
	})
	if built.Load() != 1 {
		t.Fatalf("瞬时错误不应重建 Reader（构建次数 %d）：重建会触发 leaveGroup/joinGroup 引发 rebalance 风暴", built.Load())
	}
	if fr.closed.Load() != 0 {
		t.Fatal("瞬时错误不应关闭原 Reader")
	}
}

func TestConsume_ReaderClosedErrorRebuildsReader(t *testing.T) {
	d := newTestDriver(t, baseConfig())

	var built atomic.Int32
	r1 := &fakeReader{errs: []error{io.EOF}}
	r2 := &fakeReader{items: []segkafka.Message{{Topic: "pt", Partition: 0, Offset: 1, Value: []byte("ok")}}}
	d.newReader = func(topic, group string) (readerAPI, error) {
		if built.Add(1) == 1 {
			return r1, nil
		}
		return r2, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = d.Consume(ctx, messaging.ConsumeRequest{Topic: "pt", Group: "g", Members: 1},
			func(c context.Context, ev messaging.RawEvent) bool { return true })
	}()

	waitUntilKafka(t, 2*time.Second, "Reader 已关闭时重建后消费成功", func() bool {
		_, committed := r2.snapshot()
		return len(committed) == 1
	})
	if built.Load() < 2 {
		t.Fatalf("Reader 已关闭（io.EOF）时应重建（构建次数 %d）", built.Load())
	}
	if r1.closed.Load() == 0 {
		t.Fatal("旧 Reader 应被关闭释放")
	}
}

func TestConsume_FatalFetchErrorReturnsImmediately(t *testing.T) {
	d := newTestDriver(t, baseConfig())

	var built atomic.Int32
	fr := &fakeReader{errs: []error{segkafka.GroupAuthorizationFailed, segkafka.GroupAuthorizationFailed}}
	d.newReader = func(topic, group string) (readerAPI, error) {
		built.Add(1)
		return fr, nil
	}

	done := make(chan error, 1)
	go func() {
		done <- d.Consume(context.Background(), messaging.ConsumeRequest{Topic: "pt", Group: "g", Members: 1},
			func(c context.Context, ev messaging.RawEvent) bool { return true })
	}()

	select {
	case err := <-done:
		if !errors.Is(err, segkafka.GroupAuthorizationFailed) {
			t.Fatalf("致命错误应原样返回，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("致命错误必须立刻返回，绝不能变成无限重试循环（进程装健康）")
	}
	if built.Load() != 1 {
		t.Fatalf("致命错误不应重建 Reader（构建次数 %d）", built.Load())
	}
}

func TestConsume_ConsecutiveFetchFailuresGiveUp(t *testing.T) {
	cfg := baseConfig()
	cfg.Consumer.MaxConsecutiveFailures = 2
	cfg.Consumer.ReconnectMinBackoff = time.Millisecond
	cfg.Consumer.ReconnectMaxBackoff = 2 * time.Millisecond
	d := newTestDriver(t, cfg)

	errs := make([]error, 0, 10)
	for i := 0; i < 10; i++ {
		errs = append(errs, errors.New("broker unreachable"))
	}
	fr := &fakeReader{errs: errs}
	d.newReader = func(topic, group string) (readerAPI, error) { return fr, nil }

	done := make(chan error, 1)
	go func() {
		done <- d.Consume(context.Background(), messaging.ConsumeRequest{Topic: "pt", Group: "g", Members: 1},
			func(c context.Context, ev messaging.RawEvent) bool { return true })
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("连续失败超过上限应返回错误")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("连续失败超过上限必须返回错误，绝不无限重试")
	}
}

func TestConsume_ConsecutiveCommitFailuresGiveUp(t *testing.T) {
	cfg := baseConfig()
	cfg.Consumer.MaxConsecutiveFailures = 2
	d := newTestDriver(t, cfg)

	items := make([]segkafka.Message, 0, 8)
	for i := 0; i < 8; i++ {
		items = append(items, segkafka.Message{Topic: "pt", Partition: 0, Offset: int64(i)})
	}
	fr := &fakeReader{items: items, commitErr: segkafka.InvalidTopic} // 致命提交错误
	d.newReader = func(topic, group string) (readerAPI, error) { return fr, nil }

	done := make(chan error, 1)
	go func() {
		done <- d.Consume(context.Background(), messaging.ConsumeRequest{Topic: "pt", Group: "g", Members: 1},
			func(c context.Context, ev messaging.RawEvent) bool { return true })
	}()

	select {
	case err := <-done:
		if !errors.Is(err, segkafka.InvalidTopic) {
			t.Fatalf("致命提交错误应返回，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("致命提交错误必须立刻返回")
	}
}

func TestConsume_NoReadySignalWhenTopicNotReady(t *testing.T) {
	d := newTestDriver(t, baseConfig())
	d.waitTopic = func(ctx context.Context, topic string) error { return errors.New("topic missing") }

	ready := make(chan struct{}, 1)
	err := d.Consume(context.Background(), messaging.ConsumeRequest{Topic: "pt", Group: "g", Members: 1, Ready: ready},
		func(c context.Context, ev messaging.RawEvent) bool { return true })
	if err == nil {
		t.Fatal("topic 未就绪时 Consume 应返回错误")
	}
	if len(ready) != 0 {
		t.Fatal("初始化失败时不得发 Ready（Consume 返回错误本身就是未就绪信号）")
	}
}

func TestConsume_TopicReadyBudgetIsBounded(t *testing.T) {
	cfg := baseConfig()
	cfg.Consumer.TopicReadyTimeout = 50 * time.Millisecond
	d := newTestDriver(t, cfg)
	// 模拟"topic 永远不就绪"：只有 ctx 到期才会返回
	d.waitTopic = func(ctx context.Context, topic string) error {
		<-ctx.Done()
		return ctx.Err()
	}

	ready := make(chan struct{}, 1)
	start := time.Now()
	err := d.Consume(context.Background(), messaging.ConsumeRequest{Topic: "pt", Group: "g", Members: 1, Ready: ready},
		func(c context.Context, ev messaging.RawEvent) bool { return true })
	if err == nil {
		t.Fatal("topic 就绪预算耗尽时 Consume 应返回错误")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("topic 就绪等待必须有界，实际耗时 %s", elapsed)
	}
	if len(ready) != 0 {
		t.Fatal("预算耗尽时不得发 Ready")
	}
}

func TestDriverClose_StopsActiveConsumersAndIsIdempotent(t *testing.T) {
	d := newTestDriver(t, baseConfig())
	fw := d.writer.(*fakeWriter)
	d.newReader = func(topic, group string) (readerAPI, error) { return &fakeReader{}, nil }

	ctx := context.Background()
	done := make(chan error, 1)
	go func() {
		done <- d.Consume(ctx, messaging.ConsumeRequest{Topic: "t", Group: "g", Members: 2},
			func(c context.Context, ev messaging.RawEvent) bool { return true })
	}()
	time.Sleep(30 * time.Millisecond)

	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		// 与内存驱动对齐：Driver 已关闭导致的退出返回 ErrClosed（不是"正常 ctx 取消"的 nil）
		if !errors.Is(err, messaging.ErrClosed) {
			t.Fatalf("Driver.Close 后 Consume 应返回 ErrClosed，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Driver.Close 后 Consume 未退出")
	}
	if fw.closed.Load() != 1 {
		t.Fatalf("writer 关闭次数 = %d, want 1", fw.closed.Load())
	}
}

func waitUntilKafka(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("超时未满足：%s", desc)
	}
}
