package messaging_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/deeplooplabs/igniti/contrib/messaging"
)

func TestTopicAndPublishersValidation(t *testing.T) {
	t.Run("TopicMapping 值对象固定双参", func(t *testing.T) {
		t1 := messaging.NewTopicMapping("orders", "orders")
		if t1.Logical() != "orders" || t1.Physical() != "orders" || t1.String() != "orders" || (t1 == messaging.TopicMapping{}) {
			t.Fatalf("unexpected topic: %+v", t1)
		}
		t2 := messaging.NewTopicMapping("orders", "orders-v1")
		if t2.Physical() != "orders-v1" || t2.String() != "orders(orders-v1)" {
			t.Fatalf("unexpected mapped topic: %s", t2.String())
		}
	})

	t.Run("非法 TopicMapping、重复逻辑名、空句柄报错且构造失败清理句柄", func(t *testing.T) {
		if _, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
			messaging.NewTopicMapping("", "p"): &fakeSender{},
		}); err == nil {
			t.Fatal("empty logical topic must fail")
		}
		if _, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
			messaging.NewTopicMapping("a", ""): &fakeSender{},
		}); err == nil {
			t.Fatal("explicit empty physical must fail")
		}
		s1, s2 := &fakeSender{}, &fakeSender{}
		_, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
			messaging.NewTopicMapping("same", "p1"): s1,
			messaging.NewTopicMapping("same", "p2"): s2,
		})
		if err == nil || !strings.Contains(err.Error(), "duplicate logical topic") {
			t.Fatalf("want duplicate logical topic error, got %v", err)
		}
		if s1.closeCount() != 1 || s2.closeCount() != 1 {
			t.Fatalf("construction failure must close all non-nil senders exactly once: s1=%d s2=%d", s1.closeCount(), s2.closeCount())
		}

		if _, err = messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
			messaging.NewTopicMapping("a", "a"): nil,
		}); err == nil {
			t.Fatal("nil sender must fail")
		}
	})

	t.Run("同一 Sender 实例重复注册报错且只关闭一次", func(t *testing.T) {
		shared := &fakeSender{}
		_, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
			messaging.NewTopicMapping("a", "a"): shared,
			messaging.NewTopicMapping("b", "b"): shared,
		})
		if err == nil {
			t.Fatal("duplicate sender instance must fail")
		}
		if shared.closeCount() != 1 {
			t.Fatalf("shared sender closed %d times, want 1", shared.closeCount())
		}
	})

	t.Run("topic 级选项引用未注册 topic 报 ErrUnknownTopic", func(t *testing.T) {
		_, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
			messaging.NewTopicMapping("a", "a"): &fakeSender{},
		}, messaging.WithTopicMarshaler("missing", messaging.JSONMarshaler{}))
		if !errors.Is(err, messaging.ErrUnknownTopic) {
			t.Fatalf("want ErrUnknownTopic, got %v", err)
		}
	})

	t.Run("构造失败把关闭错误 join 进返回错误", func(t *testing.T) {
		closeErr := errors.New("close failed")
		_, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
			messaging.NewTopicMapping("", ""): &fakeSender{closeErr: closeErr},
		})
		if err == nil || !strings.Contains(err.Error(), "must not be empty") || !errors.Is(err, closeErr) {
			t.Fatalf("want both validation and close error, got %v", err)
		}
	})
}

func TestPublisherBehavior(t *testing.T) {
	ctx := context.Background()

	t.Run("永不自动写任何 header（无 id/timestamp/content-type 注入），补逻辑 Destination", func(t *testing.T) {
		s := &fakeSender{}
		topic := messaging.NewTopicMapping("order.created", "order-created-v1")
		pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{topic: s})
		if err != nil {
			t.Fatal(err)
		}
		defer pm.Close(ctx)

		p, ok := pm.Get("order.created")
		if !ok || p == nil || p.Topic() != topic {
			t.Fatal("publisher not found or wrong topic")
		}
		if _, ok := pm.Get("missing"); ok {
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
		if len(m.Headers) != 1 {
			t.Fatalf("framework must NOT auto-inject any headers (id/timestamp/content-type), got %v", m.Headers)
		}
	})

	t.Run("topic 级编码器与中间件顺序及作用域隔离", func(t *testing.T) {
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
		pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
			messaging.NewTopicMapping("a", "a"): s1,
			messaging.NewTopicMapping("b", "b"): s2,
		},
			messaging.WithPublishMiddleware(mw("mgr")),
			messaging.WithTopicPublishMiddleware("a", mw("topic-a-1"), mw("topic-a-2")),
			messaging.WithTopicMarshaler("a", messaging.RawMarshaler{}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer pm.Close(ctx)

		pa, _ := pm.Get("a")
		pb, _ := pm.Get("b")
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
		want := []string{"mgr", "topic-a-1", "topic-a-2", "mgr"}
		if strings.Join(order, ",") != strings.Join(want, ",") {
			t.Fatalf("middleware order mismatch: got %v want %v", order, want)
		}
	})

	t.Run("空批次、nil 消息整批拒绝且不做部分修改、关闭后报 ErrClosed", func(t *testing.T) {
		s := &fakeSender{}
		topic := messaging.NewTopicMapping("orders", "orders")
		pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{topic: s})
		if err != nil {
			t.Fatal(err)
		}
		p, _ := pm.Get("orders")

		if err := p.Publish(ctx); err != nil || len(s.allSent()) != 0 {
			t.Fatalf("empty publish must be no-op nil, got %v", err)
		}
		m1 := messaging.NewMessage([]byte("1"))
		if err := p.Publish(ctx, m1, nil); err == nil {
			t.Fatal("batch containing nil message must fail")
		}
		if m1.Destination != "" {
			t.Fatal("m1.Destination must not be modified when batch rejected")
		}
		if len(s.allSent()) != 0 {
			t.Fatal("rejected batch must not be sent")
		}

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
		if err := p.Publish(ctx, messaging.NewMessage([]byte("x"))); !errors.Is(err, messaging.ErrClosed) {
			t.Fatalf("want ErrClosed after close, got %v", err)
		}
	})

	t.Run("Publish 可变参数批量发送：一次发多条按序到达 Sender", func(t *testing.T) {
		s := &fakeSender{}
		pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{messaging.NewTopicMapping("t", "t"): s})
		if err != nil {
			t.Fatal(err)
		}
		defer pm.Close(ctx)
		p, _ := pm.Get("t")
		m1 := messaging.NewMessage([]byte("a"), messaging.WithKey("k1"))
		m2 := messaging.NewMessage([]byte("b"), messaging.WithKey("k2"))
		if err := p.Publish(ctx, m1, m2); err != nil {
			t.Fatal(err)
		}
		sent := s.allSent()
		if len(sent) != 2 || string(sent[0].Payload) != "a" || string(sent[1].Payload) != "b" || sent[0].Destination != "t" {
			t.Fatalf("batch publish mismatch: %+v", sent)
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
