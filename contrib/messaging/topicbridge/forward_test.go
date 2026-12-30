package topicbridge_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/messaging"
	"github.com/deeplooplabs/igniti/contrib/messaging/topicbridge"
)

func TestForwardPublishesEventsInOrder(t *testing.T) {
	sender := &captureSender{}
	_, pub := newPublisher(t, sender)

	em := igniti.NewEmitter()
	topic, err := igniti.NewTopic[orderEvent](em, "order.created")
	if err != nil {
		t.Fatalf("NewTopic() error = %v", err)
	}
	if err := topicbridge.Forward(topic, pub); err != nil {
		t.Fatalf("Forward() error = %v", err)
	}

	events := []orderEvent{
		{ID: "o-1", Amount: 10},
		{ID: "o-2", Amount: 20},
		{ID: "o-3", Amount: 30},
	}
	for _, ev := range events {
		topic.Publish(context.Background(), ev)
	}

	msgs := sender.snapshot()
	if len(msgs) != len(events) {
		t.Fatalf("published %d messages, want %d", len(msgs), len(events))
	}
	for i, ev := range events {
		var got orderEvent
		if err := json.Unmarshal(msgs[i].Payload, &got); err != nil {
			t.Fatalf("message %d payload is not valid JSON: %v", i, err)
		}
		if got != ev {
			t.Errorf("message %d event = %+v, want %+v", i, got, ev)
		}
		if msgs[i].Destination != "orders.created" {
			t.Errorf("message %d Destination = %q, want orders.created", i, msgs[i].Destination)
		}
		if msgs[i].Key != "" || len(msgs[i].Headers) != 0 {
			t.Errorf("message %d has unexpected auto-filled key/headers: key=%q headers=%v", i, msgs[i].Key, msgs[i].Headers)
		}
	}
}

func TestForwardUsesPublisherMarshalerAndMessageOptions(t *testing.T) {
	type ctxKey struct{}

	sender := &captureSender{}
	_, pub := newPublisher(t, sender, messaging.WithTopicMarshaler("orders.created", messaging.RawMarshaler{}))

	em := igniti.NewEmitter()
	topic, err := igniti.NewTopic[string](em, "audit.local")
	if err != nil {
		t.Fatalf("NewTopic() error = %v", err)
	}
	if err := topicbridge.Forward(topic, pub,
		topicbridge.WithLogger(discardLogger()),
		topicbridge.WithMessageOptions(func(ctx context.Context, event any) []messaging.MessageOption {
			value, ok := event.(string)
			if !ok {
				t.Errorf("message options event type = %T, want string", event)
				return nil
			}
			if ctx.Value(ctxKey{}) != "kept" {
				t.Errorf("message options context value = %v, want kept", ctx.Value(ctxKey{}))
			}
			return []messaging.MessageOption{
				messaging.WithKey("key-" + value),
				messaging.WithHeader("x-source", "igniti.topic"),
			}
		}),
	); err != nil {
		t.Fatalf("Forward() error = %v", err)
	}

	ctx := context.WithValue(context.Background(), ctxKey{}, "kept")
	topic.Publish(ctx, "hello")

	msgs := sender.snapshot()
	if len(msgs) != 1 {
		t.Fatalf("published %d messages, want 1", len(msgs))
	}
	if got := string(msgs[0].Payload); got != "hello" {
		t.Errorf("payload = %q, want raw publisher-encoded hello", got)
	}
	if msgs[0].Key != "key-hello" {
		t.Errorf("Key = %q, want key-hello", msgs[0].Key)
	}
	if got := msgs[0].Header("x-source"); got != "igniti.topic" {
		t.Errorf("x-source header = %q, want igniti.topic", got)
	}
	if msgs[0].Destination != "orders.created" {
		t.Errorf("Destination = %q, want orders.created", msgs[0].Destination)
	}
}

func TestForwardReportsPublishAndEncodeFailures(t *testing.T) {
	t.Run("Send failure reaches WithPublishError", func(t *testing.T) {
		sendErr := errors.New("broker unavailable")
		sender := &captureSender{sendErr: sendErr}
		_, pub := newPublisher(t, sender)

		em := igniti.NewEmitter()
		topic, err := igniti.NewTopic[orderEvent](em, "order.created")
		if err != nil {
			t.Fatalf("NewTopic() error = %v", err)
		}

		var (
			calls  int
			gotEv  orderEvent
			gotErr error
		)
		if err := topicbridge.Forward(topic, pub,
			topicbridge.WithPublishError(func(_ context.Context, event any, err error) {
				calls++
				gotEv, _ = event.(orderEvent)
				gotErr = err
			}),
		); err != nil {
			t.Fatalf("Forward() error = %v", err)
		}

		want := orderEvent{ID: "o-1", Amount: 5}
		topic.Publish(context.Background(), want)

		if calls != 1 {
			t.Fatalf("publish error hook calls = %d, want 1", calls)
		}
		if gotEv != want {
			t.Errorf("hook event = %+v, want %+v", gotEv, want)
		}
		if !errors.Is(gotErr, sendErr) {
			t.Errorf("hook error = %v, want %v", gotErr, sendErr)
		}
		if sender.calls() != 1 {
			t.Errorf("sender calls = %d, want 1", sender.calls())
		}
	})

	t.Run("marshal failure skips Send and reaches hook", func(t *testing.T) {
		sender := &captureSender{}
		_, pub := newPublisher(t, sender, messaging.WithTopicMarshaler("orders.created", messaging.RawMarshaler{}))

		em := igniti.NewEmitter()
		topic, err := igniti.NewTopic[int](em, "orders.created")
		if err != nil {
			t.Fatalf("NewTopic() error = %v", err)
		}
		var gotErr error
		if err := topicbridge.Forward(topic, pub,
			topicbridge.WithPublishError(func(_ context.Context, _ any, err error) { gotErr = err }),
		); err != nil {
			t.Fatalf("Forward() error = %v", err)
		}

		topic.Publish(context.Background(), 42)

		if gotErr == nil || !strings.Contains(gotErr.Error(), "marshal payload") {
			t.Fatalf("hook error = %v, want marshal payload error", gotErr)
		}
		if sender.calls() != 0 {
			t.Errorf("sender calls = %d, want 0", sender.calls())
		}
	})

	t.Run("closed publisher surfaces ErrClosed", func(t *testing.T) {
		sender := &captureSender{}
		pubs, pub := newPublisher(t, sender)

		em := igniti.NewEmitter()
		topic, err := igniti.NewTopic[orderEvent](em, "order.created")
		if err != nil {
			t.Fatalf("NewTopic() error = %v", err)
		}
		var gotErr error
		if err := topicbridge.Forward(topic, pub,
			topicbridge.WithPublishError(func(_ context.Context, _ any, err error) { gotErr = err }),
		); err != nil {
			t.Fatalf("Forward() error = %v", err)
		}
		if err := pubs.Close(context.Background()); err != nil {
			t.Fatalf("Publishers.Close() error = %v", err)
		}

		topic.Publish(context.Background(), orderEvent{ID: "o-closed"})

		if !errors.Is(gotErr, messaging.ErrClosed) {
			t.Fatalf("hook error = %v, want ErrClosed", gotErr)
		}
	})

	t.Run("default logger records publish failure", func(t *testing.T) {
		sender := &captureSender{sendErr: errors.New("broker unavailable")}
		_, pub := newPublisher(t, sender)

		em := igniti.NewEmitter()
		topic, err := igniti.NewTopic[orderEvent](em, "order.created")
		if err != nil {
			t.Fatalf("NewTopic() error = %v", err)
		}
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, nil))
		if err := topicbridge.Forward(topic, pub, topicbridge.WithLogger(logger)); err != nil {
			t.Fatalf("Forward() error = %v", err)
		}

		topic.Publish(context.Background(), orderEvent{ID: "o-log"})

		logged := buf.String()
		for _, want := range []string{
			"topicbridge: forward event failed",
			"topic=order.created",
			"destination=orders.created",
			"broker unavailable",
		} {
			if !strings.Contains(logged, want) {
				t.Errorf("default log = %q, want substring %q", logged, want)
			}
		}
	})
}

func TestForwardValidationAndNilOptions(t *testing.T) {
	sender := &captureSender{}
	_, pub := newPublisher(t, sender)
	em := igniti.NewEmitter()
	topic, err := igniti.NewTopic[orderEvent](em, "order.created")
	if err != nil {
		t.Fatalf("NewTopic() error = %v", err)
	}

	var nilTopic *igniti.Topic[orderEvent]
	if err := topicbridge.Forward(nilTopic, pub); err == nil {
		t.Fatal("Forward(nil topic) must return an error")
	}
	if err := topicbridge.Forward(topic, nil); err == nil {
		t.Fatal("Forward(nil publisher) must return an error")
	}

	// Nil options and nil option funcs must be ignored safely.
	var nilOpt topicbridge.ForwardOption
	if err := topicbridge.Forward(topic, pub,
		nil,
		nilOpt,
		topicbridge.WithLogger(nil),
		topicbridge.WithMessageOptions(nil),
		topicbridge.WithPublishError(nil),
	); err != nil {
		t.Fatalf("Forward() with nil options error = %v", err)
	}
	topic.Publish(context.Background(), orderEvent{ID: "o-nil-options"})
	if got := len(sender.snapshot()); got != 1 {
		t.Fatalf("published %d messages after nil options, want 1", got)
	}
}

type publishUnit struct {
	topic     *igniti.Topic[orderEvent]
	published chan struct{}
}

func (u publishUnit) Up(ctx context.Context) error {
	u.topic.Publish(ctx, orderEvent{ID: "o-run", Amount: 7})
	close(u.published)
	<-ctx.Done()
	return nil
}

func (publishUnit) Down(context.Context) error { return nil }

func TestForwardWithIgnitiRun(t *testing.T) {
	sender := &captureSender{}
	pubs, pub := newPublisher(t, sender)

	em := igniti.NewEmitter()
	topic, err := igniti.NewTopic[orderEvent](em, "order.created")
	if err != nil {
		t.Fatalf("NewTopic() error = %v", err)
	}
	if err := topicbridge.Forward(topic, pub, topicbridge.WithLogger(discardLogger())); err != nil {
		t.Fatalf("Forward() error = %v", err)
	}

	unit := publishUnit{topic: topic, published: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- igniti.Run(ctx,
			[]igniti.Unit{unit},
			igniti.WithEmitter(em),
			igniti.WithClosers(pubs),
			igniti.WithSignals(),
		)
	}()

	select {
	case <-unit.published:
	case <-time.After(3 * time.Second):
		t.Fatal("unit did not publish event in time")
	}
	cancel()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}

	msgs := sender.snapshot()
	if len(msgs) != 1 {
		t.Fatalf("published %d messages, want 1", len(msgs))
	}
	var got orderEvent
	if err := json.Unmarshal(msgs[0].Payload, &got); err != nil {
		t.Fatalf("payload unmarshal error = %v", err)
	}
	if got != (orderEvent{ID: "o-run", Amount: 7}) {
		t.Errorf("forwarded event = %+v, want o-run/7", got)
	}
}
