// 命令 messaging 演示基于内存驱动的完整消息收发（零外部依赖，开箱即跑）：
// Publishers(Closer) 与 Subscriptions(Unit) 的正确轨道、Typed 订阅、按 Key 顺序并发、
// 显式 Header（零自动注入）、Retry 中间件 + DLQ 死信队列与停机预算协调。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/messaging"
	"github.com/deeplooplabs/igniti/contrib/messaging/memory"
)

const (
	logicalOrders = "order.created"
	logicalDLQ    = "order.created.DLT" // DLQErrorHandler 默认目标 = "<原逻辑目的地>.DLT"
)

// OrderCreated 是业务事件体，只关心业务字段。
type OrderCreated struct {
	OrderID string `json:"order_id"`
	Amount  int64  `json:"amount"`
	Flaky   bool   `json:"flaky,omitempty"`  // 前 2 次处理失败、第 3 次成功（演示 Retry 生效）
	Poison  bool   `json:"poison,omitempty"` // 永远失败（演示 Retry 耗尽后进入 DLQ）
}

// DeadLetter 记录一条 DLQ 消费到的死信关键信息（供测试断言与 main 日志展示）。
type DeadLetter struct {
	Key          string
	Origin       string // 来自 dlq.original-destination 头
	Reason       string // 来自 dlq.error 头
	SourceHeader string // 原消息携带的业务自定义头，应原样保留
	AttemptCount int    // 原业务订阅上这条消息总共尝试了几次
}

// Stats 汇总处理结果（并发安全，业务 handler 在多个 worker 下并发调用）。
type Stats struct {
	mu        sync.Mutex
	attempts  map[string]int
	succeeded []string
	headers   map[string]int // 正常业务消息携带的 header 总数（验证框架零自动注入）
	dead      []DeadLetter
}

func newStats() *Stats {
	return &Stats{attempts: map[string]int{}, headers: map[string]int{}}
}

func (s *Stats) noteAttempt(id string, headerCount int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts[id]++
	s.headers[id] = headerCount
	return s.attempts[id]
}

func (s *Stats) noteSuccess(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.succeeded = append(s.succeeded, id)
}

func (s *Stats) noteDead(d DeadLetter) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dead = append(s.dead, d)
}

func (s *Stats) attemptCount(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts[id]
}

func (s *Stats) snapshot() (attempts map[string]int, okIDs []string, headerCounts map[string]int, dead []DeadLetter) {
	s.mu.Lock()
	defer s.mu.Unlock()
	attempts = make(map[string]int, len(s.attempts))
	for k, v := range s.attempts {
		attempts[k] = v
	}
	okIDs = append([]string(nil), s.succeeded...)
	headerCounts = make(map[string]int, len(s.headers))
	for k, v := range s.headers {
		headerCounts[k] = v
	}
	dead = append([]DeadLetter(nil), s.dead...)
	return
}

type Config struct {
	RetryAttempts        int           // 总尝试次数（含首次）：3 = 首次 + 重试 2 次
	RetryDelay           time.Duration // 每次重试前的固定等待
	Concurrency          int           // 业务订阅 worker 并发数
	InflightTimeout      time.Duration // 订阅停机排空窗口（等正在跑的 handler 完成）
	ReceiverCloseTimeout time.Duration // 排空后关闭 Receiver（Flush 位点 + 退组）的预算
	ShutdownTimeout      time.Duration // igniti 停止阶段总预算：应 >= InflightTimeout + ReceiverCloseTimeout
}

func defaultConfig() Config {
	return Config{
		RetryAttempts:        3,
		RetryDelay:           50 * time.Millisecond,
		Concurrency:          4,
		InflightTimeout:      3 * time.Second,
		ReceiverCloseTimeout: 5 * time.Second,
		ShutdownTimeout:      12 * time.Second, // 3s + 5s = 8s < 12s
	}
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	stats := newStats()
	if err := run(context.Background(), defaultConfig(), logger, stats); err != nil {
		logger.Error("exited with error", "err", err)
		os.Exit(1)
	}
	logger.Info("bye")
}

func run(ctx context.Context, cfg Config, logger *slog.Logger, stats *Stats, extraOpts ...igniti.Option) error {
	// —— 组装段：只有这里看得到后端驱动（memory.Broker），业务 handler 只见 *Message / TypedMessage ——
	broker, err := memory.NewBroker()
	if err != nil {
		return err
	}

	// 逻辑名与物理名显式配对（NewTopic 固定双参）。逻辑名只在进程内用，物理名传给驱动。
	ordersTopic := messaging.NewTopicMapping(logicalOrders, "orders-v1")
	dlqTopic := messaging.NewTopicMapping(logicalDLQ, "orders-dlt-v1")

	pubs, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
		ordersTopic: broker.NewSender(ordersTopic.Physical()),
		dlqTopic:    broker.NewSender(dlqTopic.Physical()), // DLQ 投递也走已注册的 Publisher
	}, messaging.WithPublisherLogger(logger))
	if err != nil {
		_ = broker.Close(context.Background())
		return err
	}
	// defer 兜底装配中途报错返回（两者 Close 都幂等）；正常运行时由下方 WithClosers 关闭。
	defer func() {
		_ = pubs.Close(context.Background())
		_ = broker.Close(context.Background())
	}()

	// Group 固定在 Receiver 构造配置里，且建议始终显式写非空（与 Kafka 契约一致）。
	ordersRecv := broker.NewReceiver(ordersTopic.Physical(), memory.ConsumerConfig{Group: "order-worker"})
	dlqRecv := broker.NewReceiver(dlqTopic.Physical(), memory.ConsumerConfig{Group: "dlq-inspector"})

	subs, err := messaging.NewSubscriptions(
		map[messaging.TopicMapping]messaging.Receiver{
			ordersTopic: ordersRecv,
			dlqTopic:    dlqRecv,
		},
		messaging.WithSubscriberLogger(logger),
		// 处理链：Ack/ErrorHandler 协议（最外） → WithSubscribeMiddleware（Retry 在这一层） → 订阅中间件 → handler。
		// Retry 在 Ack 内层：重试期间绝不 Ack，全部重试仍失败才把最后一次错误交给 ErrorHandler（这里进 DLQ）。
		messaging.WithSubscribeMiddleware(messaging.Retry(cfg.RetryAttempts, cfg.RetryDelay)),
		messaging.WithErrorHandler(messaging.DLQErrorHandler(pubs, "")), // 空 dest = 默认 "<logical>.DLT"
		messaging.WithReceiverCloseTimeout(cfg.ReceiverCloseTimeout),
	)
	if err != nil {
		return err
	}

	// 逻辑 topic 只允许在 Up 之前静态订阅；SubscribeTyped 只返回 error。
	err = messaging.SubscribeTyped(subs, logicalOrders, func(hctx context.Context, tm *messaging.TypedMessage[OrderCreated]) error {
		attempt := stats.noteAttempt(tm.Payload.OrderID, len(tm.Headers))
		logger.InfoContext(hctx, "handling order",
			"order_id", tm.Payload.OrderID, "attempt", attempt,
			"key", tm.Key, "source_header", tm.Header("source"), "headers_total", len(tm.Headers))

		switch {
		case tm.Payload.Poison:
			return errors.New("order rejected permanently by risk control (poison)")
		case tm.Payload.Flaky && attempt < 3:
			return fmt.Errorf("temporary downstream timeout (attempt %d)", attempt)
		}
		stats.noteSuccess(tm.Payload.OrderID)
		return nil
	},
		messaging.WithConcurrency(cfg.Concurrency),
		messaging.WithOrdering(messaging.OrderByKey), // 相同 Key（这里用 OrderID）严格串行，不同 Key 并行
		messaging.WithInflightTimeout(cfg.InflightTimeout),
	)
	if err != nil {
		return err
	}

	// 死信用原始 Subscribe 直接读 Header 与 Key 即可（演示原始订阅入口）。
	if err := subs.Subscribe(logicalDLQ, func(hctx context.Context, m *messaging.Message) error {
		d := DeadLetter{
			Key:          m.Key,
			Origin:       m.Header(messaging.HeaderOriginalDestination),
			Reason:       m.Header(messaging.HeaderError),
			SourceHeader: m.Header("source"),
			// 死信是在第 3 次尝试失败并 Publish 到 DLQ 之后才发出的，所以此刻原订单的尝试计数必然已落定为 3。
			AttemptCount: stats.attemptCount(m.Key),
		}
		stats.noteDead(d)
		logger.WarnContext(hctx, "DLQ message consumed", "key", d.Key, "origin", d.Origin, "reason", d.Reason)
		return nil
	}, messaging.WithInflightTimeout(cfg.InflightTimeout)); err != nil {
		return err
	}

	// 业务侧只拿 *Publisher（不感知 Sender / Broker）。
	orderPub, ok := pubs.Get(logicalOrders)
	if !ok {
		return messaging.ErrUnknownTopic
	}

	// 生产者 Unit：把演示批次发完后返回 nil —— 自然完成，消费者 subs 继续运行不受打扰。
	producer := igniti.Named("demo-producer", igniti.UnitFunc(func(pctx context.Context) error {
		orders := []OrderCreated{
			{OrderID: "o-ok-1", Amount: 100},
			{OrderID: "o-flaky-1", Amount: 200, Flaky: true}, // 前 2 次失败、第 3 次成功，不进 DLQ
			{OrderID: "o-ok-2", Amount: 300},
			{OrderID: "o-poison-1", Amount: 400, Poison: true}, // 重试 3 次耗尽后进 DLQ，原消息 Ack，后续消息继续
			{OrderID: "o-poison-2", Amount: 500, Poison: true},
			{OrderID: "o-ok-3", Amount: 600},
		}
		for _, o := range orders {
			if err := orderPub.MarshalAndPublish(pctx, o,
				messaging.WithKey(o.OrderID),               // 显式 Key：OrderByKey 的分组依据，也透传给 Kafka 分区路由
				messaging.WithHeader("source", "checkout"), // 框架绝不自动写 header，要什么头显式给
			); err != nil {
				return err
			}
		}
		logger.Info("demo batch published (producer returns nil; consumers keep running until shutdown)")
		return nil
	}))

	opts := []igniti.Option{
		igniti.WithLogger(logger),
		// 停机预算公式：ShutdownTimeout >= InflightTimeout + ReceiverCloseTimeout（这里 12s >= 3s + 5s），
		// 保证排空窗口内完成的 Ack 有机会在 Receiver.Close 里 Flush 提交。
		igniti.WithShutdownTimeout(cfg.ShutdownTimeout),
		// subs 是 Unit 放进 units（框架负责 Up/Down）；pubs 是 Closer 放进 WithClosers（Unit 停后才关）。
		// 为什么把 pubs 关得比 subs 晚？① 其他业务 Unit 在收尾阶段仍可能需要发消息（如补偿事件）；② DLQ 投递需要 Publisher 活着。
		// WithClosers 为 LIFO：把 broker 放前面、pubs 放后面 → 先关 pubs（关 Sender），再关 broker（驱动本体）。
		igniti.WithClosers(broker, pubs),
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM),
	}
	opts = append(opts, extraOpts...)
	logger.Info("starting messaging demo; press Ctrl+C after batch is processed to exit gracefully")
	return igniti.Run(ctx, []igniti.Unit{igniti.Named("order-consumer", subs), producer}, opts...)
}
