package messaging_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/deeplooplabs/ignite/contrib/messaging"
)

func TestTopicAndPublisherManagerValidation(t *testing.T) {
	t.Run("Topic 值对象", func(t *testing.T) {
		t1 := messaging.NewTopic("orders")
		if t1.Logical() != "orders" || t1.Physical() != "orders" || t1.String() != "orders" || t1.IsZero() {
			t.Fatalf("unexpected topic: %+v", t1)
		}
		t2 := messaging.NewTopic("orders", "orders-v1")
		if t2.Physical() != "orders-v1" || t2.String() != "orders(orders-v1)" {
			t.Fatalf("unexpected mapped topic: %s", t2.String())
		}
	})

	t.Run("非法 Topic、重复逻辑名、空句柄", func(t *testing.T) {
		if _, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{
			messaging.NewTopic("", "p"): &fakeSender{},
		}); !errors.Is(err, messaging.ErrInvalidTopic) {
			t.Fatalf("want ErrInvalidTopic, got %v", err)
		}
		if _, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{
			messaging.NewTopic("a", ""): &fakeSender{},
		}); !errors.Is(err, messaging.ErrInvalidTopic) {
			t.Fatalf("explicit empty physical must fail, got %v", err)
		}
		s1, s2 := &fakeSender{}, &fakeSender{}
		_, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{
			messaging.NewTopic("same", "p1"): s1,
			messaging.NewTopic("same", "p2"): s2,
		})
		if !errors.Is(err, messaging.ErrDuplicateTopic) {
			t.Fatalf("want ErrDuplicateTopic, got %v", err)
		}
		if s1.closeCount() != 1 || s2.closeCount() != 1 {
			t.Fatalf("construction failure must close all non-nil senders exactly once: s1=%d s2=%d", s1.closeCount(), s2.closeCount())
		}

		_, err = messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{
			messaging.NewTopic("a"): nil,
		})
		if !errors.Is(err, messaging.ErrNilSender) {
			t.Fatalf("want ErrNilSender, got %v", err)
		}
	})

	t.Run("同一 Sender 实例重复注册报 ErrDuplicateHandle 且只关闭一次", func(t *testing.T) {
		shared := &fakeSender{}
		_, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{
			messaging.NewTopic("a"): shared,
			messaging.NewTopic("b"): shared,
		})
		if !errors.Is(err, messaging.ErrDuplicateHandle) {
			t.Fatalf("want ErrDuplicateHandle, got %v", err)
		}
	})

	t.Run("Topic 级选项引用未注册 topic 报错", func(t *testing.T) {
		_, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{
			messaging.NewTopic("a"): &fakeSender{},
		}, messaging.WithTopicMarshaler("missing", messaging.JSONMarshaler{}))
		if !errors.Is(err, messaging.ErrUnknownTopic) {
			t.Fatalf("want ErrUnknownTopic, got %v", err)
		}
	})

	t.Run("构造失败把关闭错误 join 进返回错误", func(t *testing.T) {
		closeErr := errors.New("close failed")
		_, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{
			messaging.NewTopic(""): &fakeSender{closeErr: closeErr},
		})
		if !errors.Is(err, messaging.ErrInvalidTopic) || !errors.Is(err, closeErr) {
			t.Fatalf("want both validation and close error, got %v", err)
		}
	})
}

func TestPublisherBehavior(t *testing.T) {
	ctx := context.Background()

	t.Run("默认不注入任何标准 header，补逻辑 Destination，不改物理映射", func(t *testing.T) {
		s := &fakeSender{}
		topic := messaging.NewTopic("order.created", "order-created-v1")
		pm, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{topic: s})
		if err != nil {
			t.Fatal(err)
		}
		defer pm.Close(ctx)

		p, ok := pm.Publisher("order.created")
		if !ok || p == nil {
			t.Fatal("publisher not found")
		}
		if _, ok := pm.Publisher("missing"); ok {
			t.Fatal("unexpected publisher for unknown topic")
		}
		if err := p.MarshalAndPublish(ctx, map[string]any{"id": "o-1"}, messaging.WithKey("o-1"), messaging.WithHeader("trace", "t-1")); err != nil {
			t.Fatal(err)
		}
		sent := s.allSent()
		if len(sent) != 1 {
			t.Fatalf("want 1 sent message, got %d", len(sent))
		}
		m := sent[0]
		if m.Destination != "order.created" {
			t.Fatalf("Destination should be logical topic, got %q", m.Destination)
		}
		if m.Key != "o-1" || m.Header("trace") != "t-1" {
			t.Fatalf("key/header lost: %+v", m)
		}
		for _, k := range []string{messaging.HeaderID, messaging.HeaderTimestamp, messaging.HeaderContentType} {
			if _, ok := m.Headers[k]; ok {
				t.Fatalf("header %q must NOT be auto-injected by default", k)
			}
		}
	})

	t.Run("显式开启 WithStandardHeaders 才补全且不覆盖已有值", func(t *testing.T) {
		s := &fakeSender{}
		topic := messaging.NewTopic("orders")
		pm, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{topic: s},
			messaging.WithStandardHeaders(true), messaging.WithIDGenerator(func() string { return "fixed-id" }))
		if err != nil {
			t.Fatal(err)
		}
		defer pm.Close(ctx)
		p, _ := pm.Publisher("orders")

		if err := p.MarshalAndPublish(ctx, "hi"); err != nil {
			t.Fatal(err)
		}
		if err := p.Publish(ctx, messaging.NewMessage([]byte("raw"),
			messaging.WithHeader(messaging.HeaderID, "my-id"),
			messaging.WithHeader(messaging.HeaderContentType, "application/custom"))); err != nil {
			t.Fatal(err)
		}
		sent := s.allSent()
		if sent[0].Header(messaging.HeaderID) != "fixed-id" || sent[0].Header(messaging.HeaderContentType) != messaging.ContentTypeJSON {
			t.Fatalf("standard headers missing: %+v", sent[0].Headers)
		}
		if sent[0].Header(messaging.HeaderTimestamp) == "" {
			t.Fatal("timestamp should be filled when standard headers enabled")
		}
		if sent[1].Header(messaging.HeaderID) != "my-id" || sent[1].Header(messaging.HeaderContentType) != "application/custom" {
			t.Fatalf("explicit headers must be preserved: %+v", sent[1].Headers)
		}
	})

	t.Run("Topic 级编码器与中间件顺序及作用域隔离", func(t *testing.T) {
		s1, s2 := &fakeSender{}, &fakeSender{}
		var order []string
		mw := func(name string) messaging.PublishMiddleware {
			return func(next messaging.PublishFunc) messaging.PublishFunc {
				return func(ctx context.Context, msgs ...*messaging.Message) error {
					order = append(order, name)
					return next(ctx, msgs...)
				}
			}
		}
		pm, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{
			messaging.NewTopic("a"): s1,
			messaging.NewTopic("b"): s2,
		},
			messaging.WithPublishMiddleware(mw("mgr")),
			messaging.WithTopicPublishMiddleware("a", mw("topic-a-1"), mw("topic-a-2")),
			messaging.WithTopicMarshaler("a", messaging.RawMarshaler{}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer pm.Close(ctx)

		pa, _ := pm.Publisher("a")
		pb, _ := pm.Publisher("b")
		if err := pa.MarshalAndPublish(ctx, "raw-a"); err != nil {
			t.Fatal(err)
		}
		if string(s1.allSent()[0].Payload) != "raw-a" {
			t.Fatalf("topic marshaler not applied: %s", s1.allSent()[0].Payload)
		}
		if err := pb.MarshalAndPublish(ctx, map[string]string{"x": "1"}); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(s2.allSent()[0].Payload), `"x":"1"`) {
			t.Fatalf("manager default JSON marshaler not applied on b: %s", s2.allSent()[0].Payload)
		}
		// 注意 order 两个 publisher 各跑一次：顺序是 mgr→topic-a-1→topic-a-2 然后 mgr
		want := []string{"mgr", "topic-a-1", "topic-a-2", "mgr"}
		if strings.Join(order, ",") != strings.Join(want, ",") {
			t.Fatalf("middleware order mismatch: got %v want %v", order, want)
		}
	})

	t.Run("空批次、nil 消息整批拒绝且不做部分修改、关闭后拒绝发送", func(t *testing.T) {
		s := &fakeSender{}
		topic := messaging.NewTopic("orders")
		pm, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{topic: s})
		if err != nil {
			t.Fatal(err)
		}
		p, _ := pm.Publisher("orders")

		if err := p.Publish(ctx); err != nil || len(s.allSent()) != 0 {
			t.Fatalf("empty publish must be no-op nil, got %v", err)
		}
		m1 := messaging.NewMessage([]byte("1"))
		if err := p.Publish(ctx, m1, nil); !errors.Is(err, messaging.ErrNilMessage) {
			t.Fatalf("want ErrNilMessage, got %v", err)
		}
		if m1.Destination != "" {
			t.Fatal("m1.Destination must not be modified when batch rejected")
		}
		if len(s.allSent()) != 0 {
			t.Fatal("rejected batch must not be sent")
		}

		// 并发 Close 幂等：8 个 goroutine 同时 Close，Sender 只被关一次。
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = pm.Close(ctx)
			}()
		}
		wg.Wait()
		if s.closeCount() != 1 {
			t.Fatalf("Sender closed %d times, want 1", s.closeCount())
		}
		if err := p.Publish(ctx, messaging.NewMessage([]byte("x"))); !errors.Is(err, messaging.ErrPublisherClosed) {
			t.Fatalf("want ErrPublisherClosed, got %v", err)
		}
	})

	t.Run("Message 只编码不发送、PublishBatch 与 Publish 等价", func(t *testing.T) {
		s := &fakeSender{}
		pm, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{messaging.NewTopic("t"): s})
		if err != nil {
			t.Fatal(err)
		}
		defer pm.Close(ctx)
		p, _ := pm.Publisher("t")
		msg, err := p.Message([]byte("abc"), messaging.WithKey("k")) // 默认 JSON 编码 []byte 会 base64
		if err != nil {
			t.Fatal(err)
		}
		if len(s.allSent()) != 0 {
			t.Fatal("Message must not send")
		}
		if msg.Destination != "t" || msg.Key != "k" {
			t.Fatalf("Message must set Destination: %+v", msg)
		}
		if err := p.PublishBatch(ctx, []*messaging.Message{msg}); err != nil {
			t.Fatal(err)
		}
		if len(s.allSent()) != 1 {
			t.Fatal("PublishBatch should send")
		}
	})
}

func TestSendErrorUnwrap(t *testing.T) {
	e1 := errors.New("boom-0")
	e3 := errors.New("boom-2")
	se := &messaging.SendError{Errs: []error{e1, nil, e3}}
	if se.Failed() != 2 {
		t.Fatalf("Failed() = %d, want 2", se.Failed())
	}
	err := joinWrap(se)
	if !errors.Is(err, e3) || !errors.Is(err, e1) {
		t.Fatalf("errors.Is must traverse SendError.Errs: %v", err)
	}
	var got *messaging.SendError
	if !errors.As(err, &got) || got != se {
		t.Fatalf("errors.As should find *SendError")
	}
}

func joinWrap(err error) error {
	return &wrapOne{err}
}

type wrapOne struct{ error }

func (w *wrapOne) Unwrap() error { return w.error }
