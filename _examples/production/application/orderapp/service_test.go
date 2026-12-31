package orderapp_test

import (
	"context"
	"errors"
	"testing"

	"github.com/deeplooplabs/igniti/_examples/production/application/orderapp"
	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
	"github.com/deeplooplabs/igniti/_examples/production/infrastructure/ordermem"
)

func TestCreateOrderStoresOrderAndEvent(t *testing.T) {
	store := ordermem.New()
	svc := orderapp.NewService(store)

	o, err := svc.CreateOrder(context.Background(), 4200)
	if err != nil {
		t.Fatalf("CreateOrder: %v", err)
	}
	if o.Status() != order.StatusCreated || o.CreatedAt().IsZero() {
		t.Errorf("stored order = status %q created_at %v, want created and a non-zero created_at", o.Status(), o.CreatedAt())
	}

	// 订单与它的领域事件一起生效：outbox 里正好有一条 order.created。
	var published []outbox.Event
	n, err := store.Dispatch(context.Background(), func(_ context.Context, ev outbox.Event) error {
		published = append(published, ev)
		return nil
	}, 10)
	if err != nil || n != 1 {
		t.Fatalf("Dispatch = %d, %v; want 1, nil", n, err)
	}
	if ev := published[0]; ev.Topic != order.CreatedEventName || ev.Key != o.ID() {
		t.Errorf("outbox event = %+v, want topic %q and key %q", ev, order.CreatedEventName, o.ID())
	}
}

func TestCreateOrderRejectsInvalidAmount(t *testing.T) {
	store := ordermem.New()

	_, err := orderapp.NewService(store).CreateOrder(context.Background(), 0)
	if !errors.Is(err, order.ErrInvalidAmount) {
		t.Fatalf("CreateOrder(0) error = %v, want ErrInvalidAmount", err)
	}
	if _, err := store.Dispatch(context.Background(), func(context.Context, outbox.Event) error {
		t.Error("nothing should have been stored")
		return nil
	}, 10); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
}

func TestGetOrder(t *testing.T) {
	svc := orderapp.NewService(ordermem.New())

	created, err := svc.CreateOrder(context.Background(), 1)
	if err != nil {
		t.Fatalf("CreateOrder: %v", err)
	}
	got, err := svc.GetOrder(context.Background(), created.ID())
	if err != nil {
		t.Fatalf("GetOrder: %v", err)
	}
	if got.ID() != created.ID() || got.Amount() != 1 {
		t.Errorf("GetOrder = %q amount %d, want %q amount 1", got.ID(), got.Amount(), created.ID())
	}

	if _, err := svc.GetOrder(context.Background(), "missing"); !errors.Is(err, order.ErrNotFound) {
		t.Errorf("GetOrder(missing) error = %v, want ErrNotFound", err)
	}
}

func TestConfirmOrderIsIdempotent(t *testing.T) {
	store := ordermem.New()
	svc := orderapp.NewService(store)
	ctx := context.Background()

	created, err := svc.CreateOrder(ctx, 1)
	if err != nil {
		t.Fatalf("CreateOrder: %v", err)
	}
	// 同一事件到达两次：两次确认都必须成功，结果都是 confirmed。
	for range 2 {
		if err := svc.ConfirmOrder(ctx, created.ID()); err != nil {
			t.Fatalf("ConfirmOrder: %v", err)
		}
	}
	got, err := svc.GetOrder(ctx, created.ID())
	if err != nil {
		t.Fatalf("GetOrder: %v", err)
	}
	if got.Status() != order.StatusConfirmed {
		t.Errorf("Status() = %q, want %q", got.Status(), order.StatusConfirmed)
	}

	if err := svc.ConfirmOrder(ctx, "missing"); !errors.Is(err, order.ErrNotFound) {
		t.Errorf("ConfirmOrder(missing) error = %v, want ErrNotFound", err)
	}
}

// failingRepo 让每个方法都返回同一个错误，用来验证用例原样包装仓储的错误（errors.Is 可追溯）。
type failingRepo struct{ err error }

func (r failingRepo) Add(context.Context, *order.Order) (*order.Order, error) { return nil, r.err }
func (r failingRepo) Find(context.Context, string) (*order.Order, error)      { return nil, r.err }
func (r failingRepo) Save(context.Context, *order.Order) (*order.Order, error) {
	return nil, r.err
}

func TestRepositoryErrorsAreWrapped(t *testing.T) {
	failure := errors.New("db is down")
	svc := orderapp.NewService(failingRepo{err: failure})
	ctx := context.Background()

	if _, err := svc.CreateOrder(ctx, 1); !errors.Is(err, failure) {
		t.Errorf("CreateOrder error = %v, want wrapped %v", err, failure)
	}
	if _, err := svc.GetOrder(ctx, "o-1"); !errors.Is(err, failure) {
		t.Errorf("GetOrder error = %v, want wrapped %v", err, failure)
	}
	if err := svc.ConfirmOrder(ctx, "o-1"); !errors.Is(err, failure) {
		t.Errorf("ConfirmOrder error = %v, want wrapped %v", err, failure)
	}
}
