package ordermem_test

import (
	"context"
	"errors"
	"testing"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
	"github.com/deeplooplabs/igniti/_examples/production/infrastructure/ordermem"
)

// drain 把待发布的事件全部取出。
func drain(t *testing.T, store *ordermem.Store) []outbox.Event {
	t.Helper()
	var events []outbox.Event
	for {
		n, err := store.Dispatch(context.Background(), func(_ context.Context, ev outbox.Event) error {
			events = append(events, ev)
			return nil
		}, 1000)
		if err != nil {
			t.Fatalf("Dispatch: %v", err)
		}
		if n == 0 {
			return events
		}
	}
}

func TestStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := ordermem.New()

	o, err := order.New(4200)
	if err != nil {
		t.Fatalf("order.New: %v", err)
	}
	stored, err := store.Add(ctx, o)
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	if stored.CreatedAt().IsZero() {
		t.Error("Add returned an order without created_at")
	}
	if _, err := store.Add(ctx, o); err == nil {
		t.Error("adding the same order twice succeeded, want error")
	}

	found, err := store.Find(ctx, o.ID())
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if found.ID() != o.ID() || found.Amount() != 4200 || found.Status() != order.StatusCreated {
		t.Errorf("Find = %q %d %q, want the stored order", found.ID(), found.Amount(), found.Status())
	}
	if _, err := store.Find(ctx, "missing"); !errors.Is(err, order.ErrNotFound) {
		t.Errorf("Find(missing) error = %v, want ErrNotFound", err)
	}

	// 订单与它的领域事件一起生效。
	found.Confirm()
	if _, err := store.Save(ctx, found); err != nil {
		t.Fatalf("Save: %v", err)
	}
	// 返回给调用方的是副本：改 found 改不到存储里的订单。
	found.Confirm()
	if saved, _ := store.Find(ctx, o.ID()); saved.Status() != order.StatusConfirmed {
		t.Errorf("Status() after Save = %q, want confirmed", saved.Status())
	}
	if _, err := store.Save(ctx, order.Reconstitute("missing", 1, order.StatusCreated, found.CreatedAt())); !errors.Is(err, order.ErrNotFound) {
		t.Errorf("Save(missing) error = %v, want ErrNotFound", err)
	}

	events := drain(t, store)
	if len(events) != 1 {
		t.Fatalf("outbox has %d events, want the single order.created", len(events))
	}
	if ev := events[0]; ev.Topic != order.CreatedEventName || ev.Key != o.ID() {
		t.Errorf("outbox event = %+v, want topic %q key %q", ev, order.CreatedEventName, o.ID())
	}
	if _, err := store.Dispatch(ctx, func(context.Context, outbox.Event) error { return nil }, 0); err == nil {
		t.Error("Dispatch with limit 0 succeeded, want error")
	}
}

func TestDispatchKeepsBatchWhenPublishFails(t *testing.T) {
	ctx := context.Background()
	store := ordermem.New()
	for range 3 {
		if _, err := store.Add(ctx, mustOrder(t, 10)); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}

	failure := errors.New("broker is down")
	calls := 0
	_, err := store.Dispatch(ctx, func(context.Context, outbox.Event) error {
		calls++
		if calls == 2 {
			return failure // 第二条失败：整批留在队列里
		}
		return nil
	}, 2)
	if !errors.Is(err, failure) {
		t.Fatalf("Dispatch error = %v, want wrapped %v", err, failure)
	}
	if events := drain(t, store); len(events) != 3 {
		t.Errorf("outbox has %d events after a failed dispatch, want all 3 still pending", len(events))
	}
}

func mustOrder(t *testing.T, amount int64) *order.Order {
	t.Helper()
	o, err := order.New(amount)
	if err != nil {
		t.Fatalf("order.New: %v", err)
	}
	return o
}
