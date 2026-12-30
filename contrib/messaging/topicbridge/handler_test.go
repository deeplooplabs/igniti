package topicbridge_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/messaging"
	"github.com/deeplooplabs/igniti/contrib/messaging/memory"
	"github.com/deeplooplabs/igniti/contrib/messaging/topicbridge"
)

type failingMarshaler struct{ err error }

func (m failingMarshaler) Marshal(any) ([]byte, error) { return nil, m.err }

func (m failingMarshaler) Unmarshal([]byte, any) error { return m.err }

func TestHandlerDecodesAndPublishes(t *testing.T) {
	type ctxKey struct{}

	em := igniti.NewEmitter()
	topic, err := igniti.NewTopic[orderEvent](em, "order.created")
	if err != nil {
		t.Fatalf("NewTopic() error = %v", err)
	}
	got := make(chan struct {
		ev     orderEvent
		ctxVal any
	}, 1)
	topic.Subscribe(func(ctx context.Context, ev orderEvent) {
		got <- struct {
			ev     orderEvent
			ctxVal any
		}{ev: ev, ctxVal: ctx.Value(ctxKey{})}
	})

	handler, err := topicbridge.Handler[orderEvent](topic)
	if err != nil {
		t.Fatalf("Handler() error = %v", err)
	}

	payload, err := json.Marshal(orderEvent{ID: "o-1", Amount: 42})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	ctx := context.WithValue(context.Background(), ctxKey{}, "kept")
	if err := handler(ctx, messaging.NewMessage(payload)); err != nil {
		t.Fatalf("handler() error = %v", err)
	}

	select {
	case r := <-got:
		if r.ev != (orderEvent{ID: "o-1", Amount: 42}) {
			t.Errorf("published event = %+v, want o-1/42", r.ev)
		}
		if r.ctxVal != "kept" {
			t.Errorf("published context value = %v, want kept", r.ctxVal)
		}
	case <-time.After(time.Second):
		t.Fatal("topic did not receive decoded event")
	}
}

func TestHandlerDecodeFailuresReturnErrorWithoutPublish(t *testing.T) {
	em := igniti.NewEmitter()
	topic, err := igniti.NewTopic[orderEvent](em, "order.created")
	if err != nil {
		t.Fatalf("NewTopic() error = %v", err)
	}
	var calls atomic.Int32
	topic.Subscribe(func(context.Context, orderEvent) { calls.Add(1) })

	handler, err := topicbridge.Handler[orderEvent](topic)
	if err != nil {
		t.Fatalf("Handler() error = %v", err)
	}

	if err := handler(context.Background(), messaging.NewMessage([]byte("{not-json"))); err == nil {
		t.Fatal("malformed payload must return an error")
	} else if !strings.Contains(err.Error(), `topicbridge: decode message for topic "order.created"`) {
		t.Errorf("decode error = %v, want topicbridge context", err)
	}
	if err := handler(context.Background(), nil); err == nil {
		t.Fatal("nil message must return an error")
	}
	if calls.Load() != 0 {
		t.Fatalf("topic received %d events after failed decodes, want 0", calls.Load())
	}
}

func TestHandlerOptionsAndCustomMarshaler(t *testing.T) {
	t.Run("WithMarshaler supports raw payloads", func(t *testing.T) {
		em := igniti.NewEmitter()
		topic, err := igniti.NewTopic[string](em, "audit.local")
		if err != nil {
			t.Fatalf("NewTopic() error = %v", err)
		}
		got := make(chan string, 1)
		topic.Subscribe(func(_ context.Context, ev string) { got <- ev })

		handler, err := topicbridge.Handler(topic, topicbridge.WithMarshaler(messaging.RawMarshaler{}))
		if err != nil {
			t.Fatalf("Handler() error = %v", err)
		}
		if err := handler(context.Background(), messaging.NewMessage([]byte("hello"))); err != nil {
			t.Fatalf("handler() error = %v", err)
		}
		if ev := <-got; ev != "hello" {
			t.Fatalf("event = %q, want hello", ev)
		}
	})

	t.Run("custom unmarshal error is wrapped and returned", func(t *testing.T) {
		decodeErr := errors.New("decode exploded")
		em := igniti.NewEmitter()
		topic, err := igniti.NewTopic[orderEvent](em, "order.created")
		if err != nil {
			t.Fatalf("NewTopic() error = %v", err)
		}
		handler, err := topicbridge.Handler[orderEvent](topic, topicbridge.WithMarshaler(failingMarshaler{err: decodeErr}))
		if err != nil {
			t.Fatalf("Handler() error = %v", err)
		}
		err = handler(context.Background(), messaging.NewMessage([]byte("anything")))
		if !errors.Is(err, decodeErr) {
			t.Fatalf("handler error = %v, want wrapped decode error", err)
		}
	})

	t.Run("nil option and nil marshaler restore default JSON", func(t *testing.T) {
		em := igniti.NewEmitter()
		topic, err := igniti.NewTopic[int](em, "counts.local")
		if err != nil {
			t.Fatalf("NewTopic() error = %v", err)
		}
		got := make(chan int, 1)
		topic.Subscribe(func(_ context.Context, ev int) { got <- ev })

		var nilOpt topicbridge.HandlerOption
		handler, err := topicbridge.Handler(topic, nil, nilOpt, topicbridge.WithMarshaler(nil))
		if err != nil {
			t.Fatalf("Handler() error = %v", err)
		}
		if err := handler(context.Background(), messaging.NewMessage([]byte("7"))); err != nil {
			t.Fatalf("handler() error = %v", err)
		}
		if ev := <-got; ev != 7 {
			t.Fatalf("event = %d, want 7", ev)
		}
	})
}

func TestHandlerNilTopic(t *testing.T) {
	var topic *igniti.Topic[orderEvent]
	handler, err := topicbridge.Handler(topic)
	if err == nil {
		t.Fatal("Handler(nil topic) must return an error")
	}
	if handler != nil {
		t.Fatal("Handler(nil topic) must return a nil handler")
	}
}

func TestHandlerWithSubscriptionsErrorHandler(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	broker, err := memory.NewBroker()
	if err != nil {
		t.Fatalf("memory.NewBroker() error = %v", err)
	}
	defer func() { _ = broker.Close(context.Background()) }()

	tm := messaging.NewTopicMapping("orders", "orders")
	sender := broker.NewSender(tm.Physical())
	recv := broker.NewReceiver(tm.Physical(), memory.ConsumerConfig{Group: "bridge-test"})

	em := igniti.NewEmitter()
	topic, err := igniti.NewTopic[orderEvent](em, "order.created")
	if err != nil {
		t.Fatalf("NewTopic() error = %v", err)
	}
	received := make(chan orderEvent, 1)
	topic.Subscribe(func(_ context.Context, ev orderEvent) { received <- ev })

	handler, err := topicbridge.Handler[orderEvent](topic)
	if err != nil {
		t.Fatalf("Handler() error = %v", err)
	}

	handlerErrs := make(chan error, 1)
	sm, err := messaging.NewSubscriptions(
		map[messaging.TopicMapping]messaging.Receiver{tm: recv},
		messaging.WithErrorHandler(func(_ context.Context, _ *messaging.Message, err error) error {
			handlerErrs <- err
			return nil // handled: let the framework Ack the malformed message
		}),
		messaging.WithReceiverCloseTimeout(time.Second),
	)
	if err != nil {
		t.Fatalf("NewSubscriptions() error = %v", err)
	}
	if err := sm.Subscribe(tm.Logical(), handler); err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}

	runDone := make(chan error, 1)
	go func() { runDone <- sm.Up(ctx) }()
	t.Cleanup(func() {
		downCtx, cancelDown := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelDown()
		_ = sm.Down(downCtx)
	})

	if err := broker.WaitSubscribed(ctx, tm.Physical(), 1); err != nil {
		t.Fatalf("WaitSubscribed() error = %v", err)
	}

	if err := sender.Send(ctx, messaging.NewMessage([]byte("not-json"))); err != nil {
		t.Fatalf("Send(malformed) error = %v", err)
	}
	select {
	case err := <-handlerErrs:
		if err == nil || !strings.Contains(err.Error(), "topicbridge: decode message") {
			t.Fatalf("ErrorHandler error = %v, want topicbridge decode error", err)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for decode error to reach ErrorHandler")
	}

	payload, err := json.Marshal(orderEvent{ID: "o-2", Amount: 9})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	if err := sender.Send(ctx, messaging.NewMessage(payload)); err != nil {
		t.Fatalf("Send(valid) error = %v", err)
	}
	select {
	case ev := <-received:
		if ev != (orderEvent{ID: "o-2", Amount: 9}) {
			t.Fatalf("received event = %+v, want o-2/9", ev)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for valid message to reach Topic")
	}

	downCtx, cancelDown := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelDown()
	if err := sm.Down(downCtx); err != nil {
		t.Fatalf("Down() error = %v", err)
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Up() error = %v", err)
		}
	case <-downCtx.Done():
		t.Fatal("timed out waiting for Subscriptions.Up to return")
	}
}
