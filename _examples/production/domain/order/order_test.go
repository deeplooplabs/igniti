package order

import (
	"errors"
	"testing"
	"time"
)

var fixedTime = time.Date(2026, time.December, 31, 12, 0, 0, 0, time.UTC)

func TestNewEnforcesInvariant(t *testing.T) {
	for _, amount := range []int64{0, -1} {
		if _, err := New(amount); !errors.Is(err, ErrInvalidAmount) {
			t.Errorf("New(%d) error = %v, want ErrInvalidAmount", amount, err)
		}
	}
}

func TestNewRecordsCreatedEvent(t *testing.T) {
	o, err := New(4200)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if o.Status() != StatusCreated {
		t.Errorf("Status() = %q, want %q", o.Status(), StatusCreated)
	}
	if !o.CreatedAt().IsZero() {
		t.Errorf("CreatedAt() = %v, want zero value until the order is stored", o.CreatedAt())
	}

	events := o.Events()
	if len(events) != 1 {
		t.Fatalf("Events() returned %d events, want 1", len(events))
	}
	ev, ok := events[0].(Created)
	if !ok {
		t.Fatalf("events[0] has type %T, want Created", events[0])
	}
	if ev.EventName() != CreatedEventName {
		t.Errorf("EventName() = %q, want %q", ev.EventName(), CreatedEventName)
	}
	if ev.OrderID != o.ID() || ev.Amount != 4200 {
		t.Errorf("event = %+v, want order_id %q and amount 4200", ev, o.ID())
	}

	other, err := New(1)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if other.ID() == o.ID() {
		t.Error("two orders got the same ID")
	}
}

func TestConfirmIsIdempotent(t *testing.T) {
	o, err := New(100)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	o.Confirm()
	o.Confirm() // at-least-once 投递：同一事件会到达多次
	if got := o.Status(); got != StatusConfirmed {
		t.Errorf("Status() after repeated Confirm = %q, want %q", got, StatusConfirmed)
	}
}

func TestPullEventsDrainsAggregate(t *testing.T) {
	o, err := New(100)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got := len(o.PullEvents()); got != 1 {
		t.Fatalf("PullEvents() returned %d events, want 1", got)
	}
	if got := o.Events(); len(got) != 0 {
		t.Errorf("Events() after PullEvents = %v, want empty", got)
	}
	if got := len(o.PullEvents()); got != 0 {
		t.Errorf("second PullEvents() returned %d events, want 0", got)
	}
}

func TestReconstituteHasNoPendingEvents(t *testing.T) {
	o := Reconstitute("o-1", 50, StatusConfirmed, fixedTime)
	if o.ID() != "o-1" || o.Amount() != 50 || o.Status() != StatusConfirmed || !o.CreatedAt().Equal(fixedTime) {
		t.Errorf("Reconstitute = %q %d %q %v, want o-1 50 confirmed %v", o.ID(), o.Amount(), o.Status(), o.CreatedAt(), fixedTime)
	}
	if got := len(o.Events()); got != 0 {
		t.Errorf("Events() of a rebuilt order = %v, want empty", got)
	}
}
