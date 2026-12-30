package messaging

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRunnerAbandonsStuckHandlerAfterGrace(t *testing.T) {
	oldGrace := workerExitGrace
	workerExitGrace = 50 * time.Millisecond
	defer func() { workerExitGrace = oldGrace }()

	entered := make(chan struct{})
	never := make(chan struct{})
	recv := &internalStuckReceiver{}

	sm2, err := NewSubscriptions(map[TopicMapping]Receiver{NewTopicMapping("t", "t"): recv})
	if err != nil {
		t.Fatal(err)
	}
	if err := sm2.Subscribe("t", func(ctx context.Context, m *Message) error {
		close(entered)
		<-never // 故意完全忽略 ctx，模拟死循环 handler
		return nil
	}, WithInflightTimeout(50*time.Millisecond)); err != nil {
		t.Fatal(err)
	}

	runCtx, cancelRun := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sm2.Up(runCtx) }()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("handler never entered")
	}
	cancelRun()

	select {
	case err := <-done:
		if !errors.Is(err, ErrInflightTimeout) {
			t.Fatalf("want ErrInflightTimeout, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run must not block forever on a handler that ignores ctx")
	}
	close(never) // 释放测试 goroutine
	if recv.closes != 1 {
		t.Fatalf("receiver close count = %d, want 1", recv.closes)
	}
}

type internalStuckReceiver struct {
	closes int
}

func (r *internalStuckReceiver) Receive(ctx context.Context) (<-chan *Message, <-chan error, error) {
	mc := make(chan *Message, 1)
	ec := make(chan error, 1)
	m := NewMessage([]byte("x"))
	m.SetAcknowledger(NopAcknowledger())
	mc <- m
	go func() {
		<-ctx.Done()
		close(mc)
		close(ec)
	}()
	return mc, ec, nil
}

func (r *internalStuckReceiver) Close(ctx context.Context) error {
	r.closes++
	return nil
}
