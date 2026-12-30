package messaging

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// stubReceiver 满足 Receiver 的最小桩：只服务选项装配测试，Receive/Close 不会被实际驱动。
type stubReceiver struct{}

func (stubReceiver) Receive(context.Context) (<-chan *Message, <-chan error, error) {
	return nil, nil, nil
}

func (stubReceiver) Close(context.Context) error { return nil }

func TestWithInflightTimeout(t *testing.T) {
	if DefaultInflightTimeout != 30*time.Second {
		t.Fatalf("DefaultInflightTimeout = %s, want 30s", DefaultInflightTimeout)
	}

	t.Run("未传时默认 DefaultInflightTimeout（30s）", func(t *testing.T) {
		sm, err := NewSubscriptions(map[TopicMapping]Receiver{NewTopicMapping("t", "t"): stubReceiver{}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sm.Down(context.Background()) }()
		if err := sm.Subscribe("t", func(context.Context, *Message) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if got := sm.subs[0].sub.inflightTimeout; got != DefaultInflightTimeout {
			t.Fatalf("default inflight timeout = %s, want %s", got, DefaultInflightTimeout)
		}
	})

	t.Run("显式 0 表示零预算，不折叠成默认值", func(t *testing.T) {
		sm, err := NewSubscriptions(map[TopicMapping]Receiver{NewTopicMapping("z", "z"): stubReceiver{}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sm.Down(context.Background()) }()
		if err := sm.Subscribe("z", func(context.Context, *Message) error { return nil }, WithInflightTimeout(0)); err != nil {
			t.Fatal(err)
		}
		if got := sm.subs[0].sub.inflightTimeout; got != 0 {
			t.Fatalf("explicit zero inflight timeout = %s, want 0", got)
		}
	})

	t.Run("负数在 Subscribe 报错", func(t *testing.T) {
		sm, err := NewSubscriptions(map[TopicMapping]Receiver{NewTopicMapping("n", "n"): stubReceiver{}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sm.Down(context.Background()) }()
		err = sm.Subscribe("n", func(context.Context, *Message) error { return nil }, WithInflightTimeout(-time.Second))
		if err == nil || !strings.Contains(err.Error(), "inflight timeout must not be negative") {
			t.Fatalf("negative WithInflightTimeout must fail Subscribe, got %v", err)
		}
	})
}

func TestWithReceiverCloseTimeout(t *testing.T) {
	if DefaultReceiverCloseTimeout != 10*time.Second {
		t.Fatalf("DefaultReceiverCloseTimeout = %s, want 10s", DefaultReceiverCloseTimeout)
	}

	t.Run("未传时默认 DefaultReceiverCloseTimeout（10s）", func(t *testing.T) {
		if got := newSubscriberOptions(nil).closeTimeout; got != DefaultReceiverCloseTimeout {
			t.Fatalf("default close timeout = %s, want %s", got, DefaultReceiverCloseTimeout)
		}
	})

	t.Run("显式 0 表示零预算，不折叠成默认值", func(t *testing.T) {
		got := newSubscriberOptions([]SubscriptionsOption{WithReceiverCloseTimeout(0)}).closeTimeout
		if got != 0 {
			t.Fatalf("explicit zero close timeout = %s, want 0", got)
		}
	})

	t.Run("负数在 NewSubscriptions 报错", func(t *testing.T) {
		_, err := NewSubscriptions(map[TopicMapping]Receiver{NewTopicMapping("n", "n"): stubReceiver{}},
			WithReceiverCloseTimeout(-time.Millisecond))
		if err == nil || !strings.Contains(err.Error(), "receiver close timeout must not be negative") {
			t.Fatalf("negative WithReceiverCloseTimeout must fail construction, got %v", err)
		}
	})
}

// withTempDefaultLogger 临时替换 slog.Default，返回替换值与恢复函数（测试结束后必须恢复）。
func withTempDefaultLogger(h *slog.TextHandler) (*slog.Logger, func()) {
	prev := slog.Default()
	l := slog.New(h)
	slog.SetDefault(l)
	return l, func() { slog.SetDefault(prev) }
}

func TestLoggerOptionsNilFallsBackToSlogDefault(t *testing.T) {
	setDefault, restore := withTempDefaultLogger(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
	defer restore()

	t.Run("WithPublisherLogger(nil) 与未传均得到 slog.Default()", func(t *testing.T) {
		if got := newPublisherOptions([]PublishersOption{WithPublisherLogger(nil)}).logger; got != setDefault {
			t.Fatal("WithPublisherLogger(nil) must fall back to slog.Default()")
		}
		if got := newPublisherOptions(nil).logger; got != setDefault {
			t.Fatal("no logger option must fall back to slog.Default()")
		}
	})

	t.Run("WithSubscriberLogger(nil) 与未传均得到 slog.Default()", func(t *testing.T) {
		if got := newSubscriberOptions([]SubscriptionsOption{WithSubscriberLogger(nil)}).logger; got != setDefault {
			t.Fatal("WithSubscriberLogger(nil) must fall back to slog.Default()")
		}
		if got := newSubscriberOptions(nil).logger; got != setDefault {
			t.Fatal("no logger option must fall back to slog.Default()")
		}
	})

	t.Run("显式注入的 logger 仍然优先生效", func(t *testing.T) {
		custom := slog.New(slog.NewTextHandler(io.Discard, nil))
		if got := newPublisherOptions([]PublishersOption{WithPublisherLogger(custom)}).logger; got != custom {
			t.Fatal("explicit publisher logger must be kept")
		}
		if got := newSubscriberOptions([]SubscriptionsOption{WithSubscriberLogger(custom)}).logger; got != custom {
			t.Fatal("explicit subscriber logger must be kept")
		}
	})
}

func TestLoggingNilMiddlewareUsesSlogDefault(t *testing.T) {
	var buf bytes.Buffer
	_, restore := withTempDefaultLogger(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	defer restore()

	h := Logging(nil)(func(context.Context, *Message) error { return context.DeadlineExceeded })
	msg := NewMessage([]byte("x"), WithKey("k"))
	msg.Destination = "orders"
	if err := h(context.Background(), msg); err == nil {
		t.Fatal("handler error must propagate through Logging middleware")
	}
	out := buf.String()
	if !strings.Contains(out, "message handler failed") {
		t.Fatalf("Logging(nil) must log failures to slog.Default(), got %s", out)
	}
}
