package messaging_test

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/messaging"
)

func TestMemoryDriver_GroupCompetingConsumersAndCrossGroupBroadcast(t *testing.T) {
	d := messaging.NewMemoryDriver(messaging.WithMemoryBuffer(64))
	defer d.Close(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var groupA, groupB atomic.Int32
	var wg sync.WaitGroup

	startConsumer := func(topic, group string, counter *atomic.Int32) {
		ready := make(chan struct{}, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = d.Consume(ctx, messaging.ConsumeRequest{Topic: topic, Group: group, Members: 1, Ready: ready},
				func(c context.Context, ev messaging.RawEvent) bool {
					if bytes.HasPrefix(ev.Payload, []byte("msg-")) {
						counter.Add(1)
					}
					return true
				})
		}()
		select {
		case <-ready:
		case <-time.After(time.Second):
			t.Fatal("Consume ready 信号超时")
		}
	}

	// 同 group "ga" 两个独立消费流（竞争同一 group 队列）；异 group "gb" 一个（独立广播队列）
	startConsumer("t", "ga", &groupA)
	startConsumer("t", "ga", &groupA)
	startConsumer("t", "gb", &groupB)

	// 只向干净 topic 发 50 条消息，分别统计同组与异组收到的总数
	const topic2 = "t-clean"
	startConsumer(topic2, "ga", &groupA)
	startConsumer(topic2, "ga", &groupA)
	startConsumer(topic2, "gb", &groupB)
	for i := 0; i < 50; i++ {
		if err := d.Publish(ctx, topic2, messaging.RawEvent{Payload: []byte("msg-test")}); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, 2*time.Second, "同组竞争合计 50 且异组独立收到 50", func() bool {
		return groupA.Load() == 50 && groupB.Load() == 50
	})
	time.Sleep(30 * time.Millisecond) // 再观察窗口，确认没有重复消费
	if groupA.Load() != 50 || groupB.Load() != 50 {
		t.Fatalf("groupA=%d, groupB=%d, want both 50", groupA.Load(), groupB.Load())
	}

	cancel()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("取消后 Consume 未退出")
	}
}

func TestMemoryDriver_BackpressureWhenQueueFull(t *testing.T) {
	d := messaging.NewMemoryDriver(messaging.WithMemoryBuffer(1))
	defer d.Close(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{}, 1)
	started := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_ = d.Consume(ctx, messaging.ConsumeRequest{Topic: "bt", Group: "g", Members: 1, Ready: ready}, func(c context.Context, ev messaging.RawEvent) bool {
			select {
			case <-started:
			default:
				close(started)
			}
			select {
			case <-release:
			case <-c.Done():
			}
			return true
		})
	}()
	<-ready

	// 第 1 条被 handler 拿走并阻塞，第 2 条进缓冲（容量 1），第 3 条会阻塞
	if err := d.Publish(ctx, "bt", messaging.RawEvent{Payload: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := d.Publish(ctx, "bt", messaging.RawEvent{Payload: []byte("2")}); err != nil {
		t.Fatal(err)
	}

	pubDone := make(chan error, 1)
	go func() { pubDone <- d.Publish(ctx, "bt", messaging.RawEvent{Payload: []byte("3")}) }()
	select {
	case <-pubDone:
		t.Fatal("队列已满时 Publish 应立即阻塞形成背压，而不是直接返回")
	case <-time.After(40 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-pubDone:
		if err != nil {
			t.Fatalf("释放后 Publish 应成功: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("释放队列后 Publish 仍未返回")
	}
}
