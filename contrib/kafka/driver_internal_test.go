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

	"github.com/deeplooplabs/ignite/contrib/eventbus"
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

type fakeReader struct {
	mu       sync.Mutex
	items    []segkafka.Message
	events   []string
	fetchErr error
	errOnce  bool

	committed []int64
	commitErr error
	closed    atomic.Int32
}

func (r *fakeReader) FetchMessage(ctx context.Context) (segkafka.Message, error) {
	if r.errOnce && r.fetchErr != nil {
		r.errOnce = false
		return segkafka.Message{}, r.fetchErr
	}
	r.mu.Lock()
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

func TestPublish_ConvertsFieldsAndCopiesPayload(t *testing.T) {
	fw := &fakeWriter{}
	d, err := New(baseConfig(), WithLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	d.writer = fw
	defer d.Close(context.Background())

	payload := []byte("hello")
	ts := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	err = d.Publish(context.Background(), "phys_topic", eventbus.RawEvent{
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
		if h.Key == eventbus.HeaderID && string(h.Value) == "id-123" {
			foundID = true
		}
	}
	if !foundID {
		t.Fatal("缺少 x-ignite-id header")
	}

	fw.batches = nil
	if err := d.Publish(context.Background(), "phys_topic"); err != nil || len(fw.batches) != 0 {
		t.Fatal("空事件发布应为 no-op")
	}
	_ = d.Close(context.Background())
	if err := d.Publish(context.Background(), "phys_topic", eventbus.RawEvent{Payload: []byte("x")}); !errors.Is(err, eventbus.ErrClosed) {
		t.Fatalf("关闭后 Publish 应返回 ErrClosed，实际 %v", err)
	}
}

func TestConsume_StrictSerialPerMemberAndCommitSemantics(t *testing.T) {
	d, err := New(baseConfig(), WithLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())

	fr := &fakeReader{
		items: []segkafka.Message{
			{Topic: "pt", Partition: 0, Offset: 10, Key: []byte("a"), Value: []byte("v0")},
			{Topic: "pt", Partition: 0, Offset: 11, Key: []byte("b"), Value: []byte("v1")},
			{Topic: "pt", Partition: 0, Offset: 12, Key: []byte("c"), Value: []byte("v2")},
		},
	}
	d.newReader = func(topic, group string) readerAPI { return fr }

	record := func(s string) {
		fr.mu.Lock()
		fr.events = append(fr.events, s)
		fr.mu.Unlock()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- d.Consume(ctx, eventbus.ConsumeRequest{Topic: "pt", Group: "g", Members: 1}, func(c context.Context, ev eventbus.RawEvent) bool {
			key := string(ev.Key)
			record("deliver:start:" + key)
			if key == "a" {
				time.Sleep(20 * time.Millisecond)
			}
			record("deliver:end:" + key)
			return key != "b"
		})
	}()

	waitUntilKafka(t, 2*time.Second, "全部 3 条被拉取处理", func() bool {
		fr.mu.Lock()
		defer fr.mu.Unlock()
		return len(fr.items) == 0 && len(fr.committed) == 2
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("取消 ctx 后 Consume 应返回 nil，实际 %v", err)
	}

	fr.mu.Lock()
	eventsCopy := append([]string(nil), fr.events...)
	committed := append([]int64(nil), fr.committed...)
	fr.mu.Unlock()

	wantEvents := []string{
		"fetch:10", "deliver:start:a", "deliver:end:a", "commit:10",
		"fetch:11", "deliver:start:b", "deliver:end:b",
		"fetch:12", "deliver:start:c", "deliver:end:c", "commit:12",
	}
	if len(eventsCopy) != len(wantEvents) {
		t.Fatalf("事件序列长度不符：got %v\nwant %v", eventsCopy, wantEvents)
	}
	for i := range wantEvents {
		if eventsCopy[i] != wantEvents[i] {
			t.Fatalf("第 %d 步顺序不符：got %v\nwant %v", i, eventsCopy, wantEvents)
		}
	}
	if len(committed) != 2 || committed[0] != 10 || committed[1] != 12 {
		t.Fatalf("提交位移 = %v, want [10 12]", committed)
	}
}

func TestConsume_FetchErrorRebuildsReaderWithBackoff(t *testing.T) {
	d, err := New(baseConfig(), WithLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())

	var built atomic.Int32
	r1 := &fakeReader{errOnce: true, fetchErr: errors.New("leader not available")}
	r2 := &fakeReader{items: []segkafka.Message{{Topic: "pt", Partition: 0, Offset: 1, Value: []byte("ok")}}}
	d.newReader = func(topic, group string) readerAPI {
		n := built.Add(1)
		if n == 1 {
			return r1
		}
		return r2
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = d.Consume(ctx, eventbus.ConsumeRequest{Topic: "pt", Group: "g", Members: 1}, func(c context.Context, ev eventbus.RawEvent) bool {
			return true
		})
	}()

	waitUntilKafka(t, 2*time.Second, "reader 被重建后消费成功", func() bool {
		r2.mu.Lock()
		defer r2.mu.Unlock()
		return len(r2.committed) == 1
	})
	if built.Load() < 2 {
		t.Fatalf("Fetch 失败后未重建 Reader（构建次数 %d）", built.Load())
	}
	if r1.closed.Load() == 0 {
		t.Fatal("出错的旧 Reader 应被关闭释放")
	}
}

func TestDriverClose_StopsActiveConsumersAndIsIdempotent(t *testing.T) {
	fw := &fakeWriter{}
	d, err := New(baseConfig(), WithLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	d.writer = fw
	d.newReader = func(topic, group string) readerAPI { return &fakeReader{} }

	ctx := context.Background()
	done := make(chan error, 1)
	go func() {
		done <- d.Consume(ctx, eventbus.ConsumeRequest{Topic: "t", Group: "g", Members: 2}, func(c context.Context, ev eventbus.RawEvent) bool { return true })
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
		if err != nil {
			t.Fatalf("Driver.Close 触发正常关停，Consume 不应返回错误: %v", err)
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
