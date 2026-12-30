package kafka

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/messaging"
	segkafka "github.com/segmentio/kafka-go"
)

type closerLike interface {
	Close(ctx context.Context) error
}

var _ closerLike = (*Broker)(nil)

// fakeReader 实现 readerAPI，记录每次 CommitMessages 与 Close 的先后顺序。
type fakeReader struct {
	mu sync.Mutex

	fetchFn func(ctx context.Context, call int) (segkafka.Message, error)
	calls   int

	commits   [][]segkafka.Message
	commitErr error
	events    []string // "commit" / "close"
	closed    int
}

func (r *fakeReader) FetchMessage(ctx context.Context) (segkafka.Message, error) {
	r.mu.Lock()
	r.calls++
	n := r.calls
	fn := r.fetchFn
	r.mu.Unlock()
	if fn != nil {
		return fn(ctx, n)
	}
	<-ctx.Done()
	return segkafka.Message{}, ctx.Err()
}

func (r *fakeReader) CommitMessages(ctx context.Context, msgs ...segkafka.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.commitErr != nil {
		return r.commitErr
	}
	cp := append([]segkafka.Message(nil), msgs...)
	r.commits = append(r.commits, cp)
	r.events = append(r.events, "commit")
	return nil
}

func (r *fakeReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed++
	r.events = append(r.events, "close")
	return nil
}

func (r *fakeReader) closeCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

func (r *fakeReader) snapshotCommits() [][]segkafka.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]segkafka.Message, len(r.commits))
	copy(out, r.commits)
	return out
}

func (r *fakeReader) snapshotEvents() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.events))
	copy(out, r.events)
	return out
}

type fakeWriter struct {
	mu sync.Mutex

	writeFn  func(call int, msgs []segkafka.Message) error
	calls    int
	batches  [][]segkafka.Message // 不拷贝存储，用于检验 Sender 是否已复制用户字节
	closes   int
	closeErr error
}

func (w *fakeWriter) WriteMessages(_ context.Context, msgs ...segkafka.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	cp := append([]segkafka.Message(nil), msgs...)
	w.batches = append(w.batches, cp)
	if w.writeFn != nil {
		return w.writeFn(w.calls, cp)
	}
	return nil
}

func (w *fakeWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closes++
	return w.closeErr
}

func (w *fakeWriter) counts() (int, int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls, w.closes
}

// quietLogger 供需要静默的测试显式注入：Broker 未注入日志器时默认读 slog.Default()，不再静默丢弃。
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestBroker(t *testing.T) *Broker {
	t.Helper()
	b, err := NewBroker(Config{Brokers: []string{"127.0.0.1:9092"}}, WithLogger(quietLogger()))
	if err != nil {
		t.Fatal(err)
	}
	// 默认所有 topic 就绪探测成功，避免任何真实网络
	b.probePartitions = func(context.Context, string) ([]segkafka.Partition, error) {
		return []segkafka.Partition{{Topic: "t", ID: 0}}, nil
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })
	return b
}

func TestConfigValidation(t *testing.T) {
	if _, err := NewBroker(Config{}); !errors.Is(err, ErrNoBrokers) {
		t.Fatalf("empty brokers want ErrNoBrokers, got %v", err)
	}
	if _, err := NewBroker(Config{Brokers: []string{"b"}, SASL: &SASLConfig{Username: "u", Mechanism: "BOGUS"}}); err == nil {
		t.Fatal("unsupported SASL mechanism must fail at NewBroker")
	}
	if _, err := NewBroker(Config{Brokers: []string{"b"}, SASL: &SASLConfig{Mechanism: "PLAIN"}}); err == nil {
		t.Fatal("missing SASL username must fail")
	}
	if _, err := NewBroker(Config{Brokers: []string{"b"}, TLS: &TLSConfig{Enabled: true, CAFile: "/nonexistent/ca.pem"}}); err == nil {
		t.Fatal("missing CA file must fail at construction, not runtime")
	}

	b := newTestBroker(t)
	if _, err := b.NewReceiver(ConsumerConfig{Topic: "orders", Group: ""}); !errors.Is(err, ErrGroupRequired) {
		t.Fatalf("empty group must fail at NewReceiver with ErrGroupRequired, got %v", err)
	}
	if _, err := b.NewReceiver(ConsumerConfig{Group: "g"}); !errors.Is(err, ErrTopicRequired) {
		t.Fatalf("empty topic must fail with ErrTopicRequired, got %v", err)
	}
	badConsumers := []ConsumerConfig{
		{Topic: "t", Group: "g", HeartbeatInterval: 20 * time.Second, SessionTimeout: 15 * time.Second},
		{Topic: "t", Group: "g", RebalanceTimeout: 5 * time.Second, SessionTimeout: 15 * time.Second},
		{Topic: "t", Group: "g", MinBytes: 100, MaxBytes: 50},
		{Topic: "t", Group: "g", StartOffset: "middle"},
		{Topic: "t", Group: "g", CommitInterval: -time.Second},
	}
	for i, cfg := range badConsumers {
		if _, err := b.NewReceiver(cfg); err == nil {
			t.Fatalf("bad consumer config #%d must be rejected at construction (avoid kafka-go panic)", i)
		}
	}
	if _, err := b.NewSender(ProducerConfig{}); !errors.Is(err, ErrTopicRequired) {
		t.Fatalf("sender empty topic want ErrTopicRequired, got %v", err)
	}
	if _, err := b.NewSender(ProducerConfig{Topic: "t", RequiredAcks: 7}); err == nil {
		t.Fatal("invalid RequiredAcks must be rejected")
	}

	// 默认不开启隐式自动建 topic
	var gotPCfg ProducerConfig
	b.openWriter = func(cfg ProducerConfig, _ *segkafka.Transport) writerAPI {
		gotPCfg = cfg
		return &fakeWriter{}
	}
	if _, err := b.NewSender(ProducerConfig{Topic: "t"}); err != nil {
		t.Fatal(err)
	}
	if gotPCfg.AllowAutoTopicCreation {
		t.Fatal("AllowAutoTopicCreation must default to false (no implicit broker side effect)")
	}
}

func TestSenderBehaviorAndErrors(t *testing.T) {
	b := newTestBroker(t)

	t.Run("不注入额外 header、空 Key 传 nil、复制用户字节切片", func(t *testing.T) {
		fw := &fakeWriter{}
		b.openWriter = func(ProducerConfig, *segkafka.Transport) writerAPI { return fw }
		s, err := b.NewSender(ProducerConfig{Topic: "orders-v1", BatchSize: 1})
		if err != nil {
			t.Fatal(err)
		}
		payload := []byte("hello")
		msg := messaging.NewMessage(payload, messaging.WithKey(""), messaging.WithHeader("trace", "abc"))
		if err := s.Send(context.Background(), msg); err != nil {
			t.Fatal(err)
		}
		// 修改用户原始字节与 header，不应影响 Writer 收到的记录
		payload[0] = 'X'
		msg.Headers["trace"] = "mutated"

		fw.mu.Lock()
		km := fw.batches[0][0]
		fw.mu.Unlock()
		if km.Topic != "orders-v1" || string(km.Value) != "hello" || km.Key != nil {
			t.Fatalf("unexpected kafka message: %+v value=%s", km, km.Value)
		}
		if len(km.Headers) != 1 || km.Headers[0].Key != "trace" || string(km.Headers[0].Value) != "abc" {
			t.Fatalf("headers must pass through unmodified and without injection: %+v", km.Headers)
		}

		// 空批次不调用 writer
		before, _ := fw.counts()
		if err := s.Send(context.Background()); err != nil || func() bool { n, _ := fw.counts(); return n != before }() {
			t.Fatal("empty Send must be no-op")
		}

		// 并发 Close 只关闭 Writer 一次，且不关闭共享 Broker
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); _ = s.Close(context.Background()) }()
		}
		wg.Wait()
		if _, closes := fw.counts(); closes != 1 {
			t.Fatalf("writer closed %d times, want 1", closes)
		}
		if err := s.Send(context.Background(), msg); !errors.Is(err, messaging.ErrClosed) {
			t.Fatalf("Send after Close want ErrClosed, got %v", err)
		}
	})

	t.Run("UnknownTopic 有界重试与超时、WriteErrors 映射为 SendError 且保留原错误链", func(t *testing.T) {
		fw := &fakeWriter{}
		b.openWriter = func(ProducerConfig, *segkafka.Transport) writerAPI { return fw }
		s, err := b.NewSender(ProducerConfig{Topic: "t"})
		if err != nil {
			t.Fatal(err)
		}
		fw.writeFn = func(call int, _ []segkafka.Message) error {
			if call < 3 {
				return segkafka.WriteErrors{segkafka.UnknownTopicOrPartition, nil}
			}
			return nil
		}
		if err := s.Send(context.Background(), messaging.NewMessage([]byte("a")), messaging.NewMessage([]byte("b"))); err != nil {
			t.Fatalf("UnknownTopic transient should retry and succeed: %v", err)
		}
		if calls, _ := fw.counts(); calls != 3 {
			t.Fatalf("expected 3 write attempts, got %d", calls)
		}

		// 永久 UnknownTopic + 不重试（负数预算）→ 立即失败并携带 SendError（2 条中 1 条失败）与 WriteErrors 原链
		fw2 := &fakeWriter{writeFn: func(int, []segkafka.Message) error {
			return segkafka.WriteErrors{segkafka.UnknownTopicOrPartition, nil}
		}}
		c2 := newTestBroker(t)
		c2.openWriter = func(ProducerConfig, *segkafka.Transport) writerAPI { return fw2 }
		s2, _ := c2.NewSender(ProducerConfig{Topic: "t", TopicReadyTimeout: -1})
		err = s2.Send(context.Background(), messaging.NewMessage([]byte("a")), messaging.NewMessage([]byte("b")))
		var se *messaging.SendError
		var we segkafka.WriteErrors
		if !errors.As(err, &se) || se.Failed() != 1 || !errors.As(err, &we) || !errors.Is(err, segkafka.UnknownTopicOrPartition) {
			t.Fatalf("SendError + original WriteErrors must both be inspectable: %T %v", err, err)
		}

		// 非 UnknownTopic 普通错误：整批错误，不包成误导性的全成功 SendError
		plainErr := errors.New("broker unavailable")
		fw3 := &fakeWriter{writeFn: func(int, []segkafka.Message) error { return plainErr }}
		c3 := newTestBroker(t)
		c3.openWriter = func(ProducerConfig, *segkafka.Transport) writerAPI { return fw3 }
		s3, _ := c3.NewSender(ProducerConfig{Topic: "t"})
		err = s3.Send(context.Background(), messaging.NewMessage([]byte("x")))
		if !errors.Is(err, plainErr) {
			t.Fatalf("want wrapped plain error, got %v", err)
		}
	})
}

func TestSenderCloseLeaderReportsErrorFollowersReturnNil(t *testing.T) {
	b := newTestBroker(t)
	closeErr := errors.New("writer close failed")
	fw := &fakeWriter{closeErr: closeErr}
	b.openWriter = func(ProducerConfig, *segkafka.Transport) writerAPI { return fw }
	s, err := b.NewSender(ProducerConfig{Topic: "t"})
	if err != nil {
		t.Fatal(err)
	}

	// 首个调用者拿到真实的 writer.Close 错误
	if err := s.Close(context.Background()); !errors.Is(err, closeErr) {
		t.Fatalf("leader Close want writer error, got %v", err)
	}
	// 后到者等关闭完成后返回 nil（错误只报告一次）
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("follower Close want nil, got %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.Close(context.Background()); err != nil {
				t.Errorf("concurrent follower Close want nil, got %v", err)
			}
		}()
	}
	wg.Wait()
	if _, closes := fw.counts(); closes != 1 {
		t.Fatalf("writer closed %d times, want 1", closes)
	}
}

func TestClientLoggerDefault(t *testing.T) {
	t.Run("未注入与 WithLogger(nil) 都使用 slog.Default()", func(t *testing.T) {
		b, err := NewBroker(Config{Brokers: []string{"127.0.0.1:9092"}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Close(context.Background()) })
		if b.logger != slog.Default() {
			t.Fatal("client without WithLogger must use slog.Default()")
		}

		c2, err := NewBroker(Config{Brokers: []string{"127.0.0.1:9092"}}, WithLogger(nil))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c2.Close(context.Background()) })
		if c2.logger != slog.Default() {
			t.Fatal("WithLogger(nil) must fall back to slog.Default()")
		}
	})

	t.Run("显式注入的 logger 生效", func(t *testing.T) {
		custom := quietLogger()
		b, err := NewBroker(Config{Brokers: []string{"127.0.0.1:9092"}}, WithLogger(custom))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Close(context.Background()) })
		if b.logger != custom {
			t.Fatal("explicit logger must be kept")
		}
	})
}

func TestOffsetTrackerAndCommitter(t *testing.T) {
	tr := newOffsetTracker()
	e0 := tr.Dispatch(0, 100)
	e1 := tr.Dispatch(0, 101)
	e2 := tr.Dispatch(0, 102)
	eP1 := tr.Dispatch(1, 50)

	// 先完成 101、102 和分区 1 的 50：分区 0 的 100 未完成，绝不能推进分区 0！
	tr.Done(e1)
	tr.Done(e2)
	tr.Done(eP1)
	p := tr.TakePending()
	if _, exists := p[0]; exists {
		t.Fatalf("partition 0 must not advance past unfinished offset 100, pending=%v", p)
	}
	if p[1] != 51 {
		t.Fatalf("partition 1 next should be 51, got %d", p[1])
	}
	// 完成 100 → 连续前缀直接推进到 103（101、102 已完成被合并），只提交一次。
	if !tr.Done(e0) {
		t.Fatal("completing head of queue must advance prefix")
	}
	p2 := tr.TakePending()
	if p2[0] != 103 {
		t.Fatalf("partition 0 next should jump to 103 after head completes, got %v", p2)
	}

	// Committer：运行期提交失败后由 Stop 后的 Flush 重试成功；Flush 始终失败则诚实报错。
	var attempts atomic.Int32
	cm := newOffsetCommitter(tr, func(_ context.Context, next map[int32]int64) error {
		if attempts.Add(1) <= 2 {
			return errors.New("broker busy")
		}
		if next[0] != 103 {
			t.Errorf("commit got wrong next map: %v", next)
		}
		return nil
	}, 0, 200*time.Millisecond, nil)

	ctx := context.Background()
	go cm.Run(ctx)
	cm.Notify()
	time.Sleep(50 * time.Millisecond)
	cm.Stop()
	fctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := cm.Flush(fctx); err != nil {
		t.Fatalf("Flush should retry failed commits and succeed, got %v", err)
	}

	// 永远失败时 Flush 在预算内重试并返回错误（含未提交位点）
	trA := newOffsetTracker()
	en := trA.Dispatch(0, 5)
	trA.Done(en)
	alwaysFail := newOffsetCommitter(trA, func(context.Context, map[int32]int64) error {
		return errors.New("still down")
	}, 0, 20*time.Millisecond, nil)
	fctx2, cancel2 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel2()
	ferr := alwaysFail.Flush(fctx2)
	if ferr == nil || !errors.Is(ferr, context.DeadlineExceeded) {
		t.Fatalf("Flush must report failure when budget exhausted without broker ack, got %v", ferr)
	}
}

func TestReceiverTopicReadinessAndPumps(t *testing.T) {
	t.Run("topic 未就绪超预算立即报错且不创建 Reader", func(t *testing.T) {
		b := newTestBroker(t)
		b.probePartitions = func(context.Context, string) ([]segkafka.Partition, error) {
			return nil, errNoPartitions
		}
		opened := atomic.Int32{}
		b.openReader = func(segafkaConfig) (readerAPI, error) {
			opened.Add(1)
			return &fakeReader{}, nil
		}
		r, err := b.NewReceiver(ConsumerConfig{Topic: "missing-topic", Group: "g", TopicReadyTimeout: 80 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		mc, ec, err := r.Receive(context.Background())
		if err == nil || mc != nil || ec != nil {
			t.Fatalf("unready topic must return immediate error with nil channels, got mc=%v ec=%v err=%v", mc, ec, err)
		}
		if opened.Load() != 0 {
			t.Fatal("Reader must not be created when topic is not visible")
		}
		_ = r.Close(context.Background())
	})

	t.Run("可恢复拉取失败内部退避重试不走 errCh、不重建 Reader；致命错误走 errCh", func(t *testing.T) {
		b := newTestBroker(t)
		rf := &fakeReader{}
		rf.fetchFn = func(_ context.Context, call int) (segkafka.Message, error) {
			switch call {
			case 1:
				return segkafka.Message{}, errors.New("connection refused")
			case 2:
				return segkafka.Message{}, segkafka.UnknownTopicOrPartition // topic 运维状态：非致命，继续等
			case 3:
				return segkafka.Message{Topic: "orders", Partition: 2, Offset: 7, Key: nil, Value: []byte("ok")}, nil
			default:
				return segkafka.Message{}, io.EOF // 模拟外部意外关闭
			}
		}
		opens := atomic.Int32{}
		b.openReader = func(cfg segafkaConfig) (readerAPI, error) {
			opens.Add(1)
			if cfg.CommitInterval != 0 || cfg.GroupID != "g" || cfg.Topic != "orders" {
				t.Errorf("unexpected ReaderConfig: %+v", cfg)
			}
			return rf, nil
		}
		r, _ := b.NewReceiver(ConsumerConfig{Topic: "orders", Group: "g",
			ReconnectMinBackoff: 5 * time.Millisecond, ReconnectMaxBackoff: 20 * time.Millisecond})
		mc, ec, err := r.Receive(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		select {
		case m := <-mc:
			if m.Partition != 2 || string(m.Payload) != "ok" || m.Headers == nil || Offset(m) != 7 || Topic(m) != "orders" {
				t.Fatalf("unexpected delivered message: %+v", m)
			}
		case err := <-ec:
			t.Fatalf("recoverable fetch errors must NOT go to errCh, got %v", err)
		case <-ctx.Done():
			t.Fatal("timeout waiting for recovered message")
		}
		// 下一次拉取 io.EOF（非 ctx 停止）→ 应作为不可恢复错误上报到 errCh，且 msgCh 先关、errCh 后关
		for {
			_, ok := <-mc
			if !ok {
				break
			}
		}
		e, ok := <-ec
		if !ok || e == nil {
			t.Fatalf("expected io.EOF unexpected close error in errCh, got %v ok=%v", e, ok)
		}
		if _, stillOpen := <-ec; stillOpen {
			t.Fatal("errCh must be closed after reporting error")
		}
		if opens.Load() != 1 {
			t.Fatalf("Reader must not be rebuilt on non-EOF errors, opens=%d", opens.Load())
		}
		cctx, ccancel := context.WithTimeout(context.Background(), time.Second)
		_ = r.Close(cctx)
		ccancel()

		// 致命错误 SASL/授权失败 → 立即走 errCh
		c2 := newTestBroker(t)
		rf2 := &fakeReader{fetchFn: func(context.Context, int) (segkafka.Message, error) {
			return segkafka.Message{}, segkafka.TopicAuthorizationFailed
		}}
		c2.openReader = func(segafkaConfig) (readerAPI, error) { return rf2, nil }
		r2, _ := c2.NewReceiver(ConsumerConfig{Topic: "orders", Group: "g"})
		_, ec2, err := r2.Receive(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		select {
		case e := <-ec2:
			if !errors.Is(e, segkafka.TopicAuthorizationFailed) {
				t.Fatalf("want authorization error, got %v", e)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("fatal error must be reported on errCh promptly")
		}
		_ = r2.Close(context.Background())
	})
}

func TestEndToEndCoreWithFakeKafkaReaderOffsetSemantics(t *testing.T) {
	t.Run("并发乱序完成 + 停机排空后 Flush：只提交连续已确认前缀，关闭晚于最终提交", func(t *testing.T) {
		b := newTestBroker(t)
		rf := &fakeReader{}
		rf.fetchFn = func(ctx context.Context, call int) (segkafka.Message, error) {
			if call <= 3 {
				return segkafka.Message{
					Topic: "orders", Partition: 0, Offset: int64(call - 1),
					Value: []byte{byte(call - 1)},
				}, nil
			}
			<-ctx.Done()
			return segkafka.Message{}, ctx.Err()
		}
		b.openReader = func(segafkaConfig) (readerAPI, error) { return rf, nil }
		r, _ := b.NewReceiver(ConsumerConfig{Topic: "orders", Group: "g"})
		sm, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("orders", "orders"): r,
		})
		if err != nil {
			t.Fatal(err)
		}
		gate0 := make(chan struct{})
		entered0 := make(chan struct{})
		if err := sm.Subscribe("orders", func(ctx context.Context, m *messaging.Message) error {
			// OrderByKey 下三条消息不同 Key 可分到不同 worker；这里用 Offset 区分：offset 0 卡住，offset 1、2 先完成
			if Offset(m) == 0 {
				close(entered0)
				select {
				case <-gate0:
				case <-ctx.Done():
				}
			}
			return nil
		}, messaging.WithConcurrency(3), messaging.WithOrdering(messaging.OrderByKey)); err != nil {
			// Offset 1、2 的 Key 为 0x01、0x02 大概率不同槽，但即便同槽也不影响正确性验证
			t.Fatal(err)
		}
		// 用 OrderByKey 时无显式 Key → Key 为空轮询？fromKafkaMessage 里 string(m.Key) 为空 ""，OrderByKey 无 Key 轮询 → 必分到不同 worker
		runCtx, cancelRun := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- sm.Up(runCtx) }()

		select {
		case <-entered0:
		case <-time.After(2 * time.Second):
			t.Fatal("handler for offset 0 did not start")
		}
		// 等 offset 1、2 完成 Ack（tracker.Done 已标 done，但前缀卡在 0 不能提交！）
		time.Sleep(80 * time.Millisecond)
		for _, batch := range rf.snapshotCommits() {
			for _, m := range batch {
				if m.Offset >= 0 { // 分区 0 任何 offset>=0 的提交都意味着 next>=1，跳过了未完成的 offset 0
					t.Fatalf("offset 0 unacked but committed message %+v", m)
				}
			}
		}

		cancelRun() // 进入排空阶段（在途 handler ctx 不被取消）
		time.Sleep(30 * time.Millisecond)
		close(gate0) // offset 0 在排空窗口内完成并 Ack
		if err := <-runDone; err != nil {
			t.Fatalf("graceful Run want nil error, got %v", err)
		}

		// 最终提交必须有 next = 3（kafka.Message.Offset = 2），且最后一次 commit 排在所有 close 之前
		commits := rf.snapshotCommits()
		var maxNext int64
		for _, batch := range commits {
			for _, m := range batch {
				if next := m.Offset + 1; next > maxNext {
					maxNext = next
				}
			}
		}
		if maxNext != 3 {
			t.Fatalf("after all 3 acked and drained, committed next must be 3, got %d (commits=%v)", maxNext, commits)
		}
		ev := rf.snapshotEvents()
		if len(ev) == 0 || ev[len(ev)-1] != "close" {
			t.Fatalf("reader must be closed after final commit flush, events=%v", ev)
		}
		if rf.closeCount() != 1 {
			t.Fatalf("reader closed %d times, want 1", rf.closeCount())
		}
	})

	t.Run("消息处理失败默认不 Ack：Flush 停在失败消息之前，不跳位点", func(t *testing.T) {
		b := newTestBroker(t)
		rf := &fakeReader{}
		rf.fetchFn = func(ctx context.Context, call int) (segkafka.Message, error) {
			if call <= 3 {
				return segkafka.Message{Topic: "orders", Partition: 0, Offset: int64(call - 1), Key: []byte{byte('a' + call - 1)}, Value: []byte("v")}, nil
			}
			<-ctx.Done()
			return segkafka.Message{}, ctx.Err()
		}
		b.openReader = func(segafkaConfig) (readerAPI, error) { return rf, nil }
		r, _ := b.NewReceiver(ConsumerConfig{Topic: "orders", Group: "g"})
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("orders", "orders"): r,
		})
		if err := sm.Subscribe("orders", func(_ context.Context, m *messaging.Message) error {
			if Offset(m) == 1 {
				return errors.New("offset 1 failed")
			}
			return nil
		}, messaging.WithConcurrency(1)); err != nil {
			t.Fatal(err)
		}
		err := <-startRun(sm)
		if err == nil || !containsSub(err.Error(), "offset 1 failed") {
			t.Fatalf("Run should fail with offset 1 error, got %v", err)
		}
		// 所有 CommitMessages 中提交的最大位点不能超过 offset 0（next=1，即 kafka.Message.Offset=0），
		// 因为失败的 offset 1 未确认，后面的 offset 2 即便没跑完也绝不连带提交。
		for _, batch := range rf.snapshotCommits() {
			for _, m := range batch {
				if m.Offset > 0 {
					t.Fatalf("commit must not skip failed offset 1, committed msg offset=%d", m.Offset)
				}
			}
		}
	})

	t.Run("Close 开始后 Ack 为 no-op 且并发安全", func(t *testing.T) {
		b := newTestBroker(t)
		rf := &fakeReader{fetchFn: func(ctx context.Context, call int) (segkafka.Message, error) {
			if call == 1 {
				return segkafka.Message{Topic: "orders", Partition: 0, Offset: 5, Value: []byte("x")}, nil
			}
			<-ctx.Done()
			return segkafka.Message{}, ctx.Err()
		}}
		b.openReader = func(segafkaConfig) (readerAPI, error) { return rf, nil }
		r, _ := b.NewReceiver(ConsumerConfig{Topic: "orders", Group: "g"})
		mc, _, err := r.Receive(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		m := <-mc
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if i%2 == 0 {
					_ = r.Close(ctx)
				} else {
					_ = m.Ack(ctx)
				}
			}(i)
		}
		wg.Wait()
		_ = m.Ack(ctx)
		if rf.closeCount() != 1 {
			t.Fatalf("Reader.Close called %d times, want 1", rf.closeCount())
		}
	})
}

// logBuffer 是并发安全的日志捕获，供断言 recover 分支确实记了日志。
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// panicCommitReader 的提交一律 panic，用来验证提交路径上的 recover。
type panicCommitReader struct {
	*fakeReader
	commits atomic.Int32
}

func (r *panicCommitReader) CommitMessages(context.Context, ...segkafka.Message) error {
	r.commits.Add(1)
	panic("commit exploded")
}

// panicCloseReader / panicCloseWriter 只在关闭时 panic，其余行为沿用假实现。
type panicCloseReader struct{ *fakeReader }

func (r *panicCloseReader) Close() error { panic("reader close exploded") }

type panicCloseWriter struct{ fakeWriter }

func (w *panicCloseWriter) Close() error { panic("writer close exploded") }

// 驱动自起的 goroutine 出了 panic 不打崩进程：能交还调用方的转成带堆栈的错误，不能的记 Error 日志。
func TestSelfSpawnedGoroutinesRecoverPanics(t *testing.T) {
	t.Run("泵 panic：转成带堆栈的致命错误经 errCh 上报，通道按契约关闭，Close 仍能完成", func(t *testing.T) {
		b := newTestBroker(t)
		rf := &fakeReader{}
		rf.fetchFn = func(context.Context, int) (segkafka.Message, error) { panic("kafka-go exploded") }
		b.openReader = func(segafkaConfig) (readerAPI, error) { return rf, nil }
		r, err := b.NewReceiver(ConsumerConfig{Topic: "orders", Group: "g"})
		if err != nil {
			t.Fatal(err)
		}
		mc, ec, err := r.Receive(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := <-mc; ok {
			t.Fatal("msgCh must be closed after the pump panicked")
		}
		e, ok := <-ec
		if !ok || e == nil {
			t.Fatalf("pump panic must be reported on errCh, got %v ok=%v", e, ok)
		}
		if !containsSub(e.Error(), "pump panicked") || !containsSub(e.Error(), "kafka-go exploded") ||
			!containsSub(e.Error(), "goroutine ") {
			t.Fatalf("panic error must carry the panic value and a stack, got %v", e)
		}
		if _, stillOpen := <-ec; stillOpen {
			t.Fatal("errCh must be closed after reporting the panic")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := r.Close(ctx); err != nil {
			t.Fatalf("Close after a pump panic must still finish, got %v", err)
		}
		if rf.closeCount() != 1 {
			t.Fatalf("Reader.Close called %d times, want 1", rf.closeCount())
		}
	})

	t.Run("提交循环 panic：记 Error 并停止周期提交；Close 的最后一次 Flush 仍会执行，它也 panic 时转成关闭错误且照样关闭 Reader", func(t *testing.T) {
		logs := &logBuffer{}
		b := newTestBroker(t)
		b.logger = slog.New(slog.NewTextHandler(logs, nil))
		rf := &fakeReader{}
		rf.fetchFn = func(ctx context.Context, call int) (segkafka.Message, error) {
			if call == 1 {
				return segkafka.Message{Topic: "orders", Partition: 0, Offset: 5, Value: []byte("pay")}, nil
			}
			<-ctx.Done()
			return segkafka.Message{}, ctx.Err()
		}
		pr := &panicCommitReader{fakeReader: rf}
		b.openReader = func(segafkaConfig) (readerAPI, error) { return pr, nil }
		r, err := b.NewReceiver(ConsumerConfig{Topic: "orders", Group: "g"})
		if err != nil {
			t.Fatal(err)
		}
		mc, _, err := r.Receive(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		m, ok := <-mc
		if !ok {
			t.Fatal("expected the first fetched message")
		}
		if err := m.Ack(context.Background()); err != nil {
			t.Fatal(err)
		}
		// CommitInterval 默认 0：Ack 推进连续前缀后立即唤醒提交循环，提交函数在那里 panic。
		deadline := time.Now().Add(2 * time.Second)
		for pr.commits.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if pr.commits.Load() == 0 {
			t.Fatal("commit loop never attempted a commit")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		err = r.Close(ctx)
		if err == nil || !containsSub(err.Error(), "flush offsets") || !containsSub(err.Error(), "commit exploded") {
			t.Fatalf("Close must report the Flush panic as an error, got %v", err)
		}
		if !containsSub(logs.String(), "commit loop panicked") {
			t.Fatalf("commit loop panic must be logged at Error level, got logs: %s", logs.String())
		}
		if rf.closeCount() != 1 {
			t.Fatalf("Reader must still be closed after a Flush panic, got %d", rf.closeCount())
		}
	})

	t.Run("Reader 关闭 panic：记日志，不升级为关闭错误", func(t *testing.T) {
		logs := &logBuffer{}
		b := newTestBroker(t)
		b.logger = slog.New(slog.NewTextHandler(logs, nil))
		pr := &panicCloseReader{fakeReader: &fakeReader{}}
		b.openReader = func(segafkaConfig) (readerAPI, error) { return pr, nil }
		r, err := b.NewReceiver(ConsumerConfig{Topic: "orders", Group: "g"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := r.Receive(context.Background()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := r.Close(ctx); err != nil {
			t.Fatalf("Close must succeed when only Reader.Close panics, got %v", err)
		}
		if !containsSub(logs.String(), "reader close panicked") {
			t.Fatalf("reader close panic must be logged, got logs: %s", logs.String())
		}
	})

	t.Run("Sender 关闭 panic：转成关闭错误交还首个调用者，后到者返回 nil", func(t *testing.T) {
		b := newTestBroker(t)
		b.openWriter = func(ProducerConfig, *segkafka.Transport) writerAPI { return &panicCloseWriter{} }
		s, err := b.NewSender(ProducerConfig{Topic: "orders-v1"})
		if err != nil {
			t.Fatal(err)
		}
		err = s.Close(context.Background())
		if err == nil || !containsSub(err.Error(), "close writer") || !containsSub(err.Error(), "writer close exploded") {
			t.Fatalf("Close must report the writer close panic, got %v", err)
		}
		if err := s.Close(context.Background()); err != nil {
			t.Fatalf("later Close callers must return nil, got %v", err)
		}
	})
}

func startRun(sm *messaging.Subscriptions) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- sm.Up(context.Background()) }()
	return ch
}

func containsSub(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
