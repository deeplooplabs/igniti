package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sort"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/messaging"
	"github.com/deeplooplabs/igniti/contrib/messaging/memory"
)

func TestRetryAndDLQEndToEnd(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	stats := newStats()
	cfg := defaultConfig()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, logger, stats, igniti.WithSignals())
	}()

	// 等预期结果全部出现：4 条成功（3 普通 + 1 flaky）、2 条死信（2 poison）。纯背压不丢消息，最终会齐。
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, okIDs, _, dead := stats.snapshot()
		if len(okIDs) >= 4 && len(dead) >= 2 {
			break
		}
		if time.Now().After(deadline) {
			_, ok, _, d := stats.snapshot()
			t.Fatalf("timed out waiting for outcomes: succeeded=%v dead=%+v", ok, d)
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("graceful shutdown returned error: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("run did not return within ShutdownTimeout")
	}

	attempts, okIDs, headerCounts, dead := stats.snapshot()
	sort.Strings(okIDs)
	wantOK := []string{"o-flaky-1", "o-ok-1", "o-ok-2", "o-ok-3"}
	if len(okIDs) != len(wantOK) {
		t.Fatalf("succeeded = %v, want %v", okIDs, wantOK)
	}
	for i := range wantOK {
		if okIDs[i] != wantOK[i] {
			t.Fatalf("succeeded = %v, want %v", okIDs, wantOK)
		}
	}

	// Retry 总尝试次数精确断言：正常 1 次、flaky 第 3 次成功（共 3 次）、poison 3 次耗尽后转 DLQ。
	if attempts["o-ok-1"] != 1 || attempts["o-flaky-1"] != 3 || attempts["o-poison-1"] != 3 || attempts["o-poison-2"] != 3 {
		t.Fatalf("unexpected attempt counts: %v", attempts)
	}

	// 零自动 header：每条正常消息只带调用方显式写的 1 个 header（没有 id/timestamp/content-type）。
	for id, n := range headerCounts {
		if n != 1 {
			t.Fatalf("order %s header count = %d, want 1 (framework must not inject headers)", id, n)
		}
	}

	// DLQ 内容契约：保留原 Key 与业务头，追加 dlq.original-destination 与 dlq.error；原订阅未被毒丸卡死。
	deadByKey := map[string]DeadLetter{}
	for _, d := range dead {
		deadByKey[d.Key] = d
	}
	for _, key := range []string{"o-poison-1", "o-poison-2"} {
		d, ok := deadByKey[key]
		if !ok {
			t.Fatalf("missing DLQ message for key %s: %+v", key, dead)
		}
		if d.Origin != logicalOrders || d.Reason == "" || d.SourceHeader != "checkout" {
			t.Fatalf("unexpected DLQ headers for %s: %+v", key, d)
		}
		if d.AttemptCount != 3 {
			t.Fatalf("poison %s attempt count = %d, want 3 (retried before DLQ)", key, d.AttemptCount)
		}
	}
}

// 对照组：不配置 DLQErrorHandler 时，默认 ErrorHandler 让失败返回非 nil → 不 Ack、订阅失败退出 → 触发 igniti fail-fast。
func TestDefaultErrorHandlerStopsSubscriptionAndApp(t *testing.T) {
	broker, err := memory.NewBroker()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = broker.Close(context.Background()) }()

	topic := messaging.NewTopicMapping("jobs", "jobs-phys")
	sender := broker.NewSender(topic.Physical())
	recv := broker.NewReceiver(topic.Physical(), memory.ConsumerConfig{Group: "g1"})

	pubs, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{topic: sender})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pubs.Close(context.Background()) }()

	subs, err := messaging.NewSubscriptions(
		map[messaging.TopicMapping]messaging.Receiver{topic: recv},
		messaging.WithSubscribeMiddleware(messaging.Retry(2, time.Millisecond)),
		// 不传 WithErrorHandler：默认原样返回错误 → 不 Ack，订阅结束
	)
	if err != nil {
		t.Fatal(err)
	}

	errBoom := errors.New("always fails")
	calls := 0
	if err := subs.Subscribe("jobs", func(context.Context, *messaging.Message) error {
		calls++
		return errBoom
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 内存驱动新 Group 默认从最早保留日志开始读（StartFromLatest=false），先发布也能被消费到，无启动竞态。
	p, ok := pubs.Get("jobs")
	if !ok {
		t.Fatal("publisher not found")
	}

	err = igniti.Run(ctx, []igniti.Unit{
		subs,
		igniti.UnitFunc(func(uctx context.Context) error {
			// 直接通过 Sender 或 Publisher 发一条原始消息
			return p.Publish(uctx, messaging.NewMessage([]byte("payload"), messaging.WithKey("k1")))
		}),
	},
		igniti.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		igniti.WithSignals(),
		igniti.WithShutdownTimeout(3*time.Second),
		igniti.WithClosers(pubs),
	)
	if err == nil {
		t.Fatal("expected fail-fast error from failed subscription, got nil")
	}
	if !errors.Is(err, errBoom) {
		t.Fatalf("run error = %v, want errors.Is ErrBoom", err)
	}
	if calls != 2 { // Retry(2) → 执行 2 次后放弃
		t.Fatalf("handler calls = %d, want 2", calls)
	}
}
