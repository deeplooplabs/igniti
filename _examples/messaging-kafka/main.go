// 命令 messaging-kafka 演示真实 Kafka 下的生产消费：
// 显式共享 kafka.Broker、topic 预建（绝不主动建 topic）、Group 非空、
// Retry + DLQ、WithClosers LIFO 所有权顺序与停机位点 Flush 预算协调。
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
	"github.com/deeplooplabs/igniti/contrib/config"
	"github.com/deeplooplabs/igniti/contrib/messaging"
	kafka "github.com/deeplooplabs/igniti/contrib/messaging/kafka"
)

const (
	logicalOrders = "order.created"
	logicalDLQ    = "order.created.DLT" // DLQErrorHandler 默认目标 = "<原逻辑目的地>.DLT"
)

// OrderCreated 是业务消息体。
type OrderCreated struct {
	OrderID string `json:"order_id"`
	Amount  int64  `json:"amount"`
	Flaky   bool   `json:"flaky,omitempty"`
	Poison  bool   `json:"poison,omitempty"`
}

type DeadLetter struct {
	Key          string
	Origin       string
	Reason       string
	SourceHeader string
	AttemptCount int
}

// Stats 并发安全地汇总处理结果，供 main 日志与集成测试断言。
type Stats struct {
	mu        sync.Mutex
	attempts  map[string]int
	succeeded []string
	headers   map[string]int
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

// Config 直接用 contrib/config 加载（kafka.Config 自带 yaml/json tag）。
type Config struct {
	Kafka                kafka.Config  `yaml:"kafka"`
	OrdersPhysical       string        `yaml:"orders_physical" env:"EX_ORDERS_PHYSICAL"`
	DLQPhysical          string        `yaml:"dlq_physical" env:"EX_DLQ_PHYSICAL"`
	Group                string        `yaml:"group" env:"EX_GROUP"`
	DLQGroup             string        `yaml:"dlq_group" env:"EX_DLQ_GROUP"`
	RetryAttempts        int           `yaml:"retry_attempts"`
	RetryDelay           time.Duration `yaml:"retry_delay"`
	Concurrency          int           `yaml:"concurrency"`
	InflightTimeout      time.Duration `yaml:"inflight_timeout"`
	ReceiverCloseTimeout time.Duration `yaml:"receiver_close_timeout"`
	ShutdownTimeout      time.Duration `yaml:"shutdown_timeout"`
	PublishDemo          bool          `yaml:"publish_demo"`
}

func defaultConfig() Config {
	return Config{
		Kafka: kafka.Config{
			Brokers:  []string{"127.0.0.1:19092"},
			ClientID: "igniti-example-kafka",
		},
		OrdersPhysical:       "orders-v1",
		DLQPhysical:          "orders-dlt-v1",
		Group:                "order-worker",
		DLQGroup:             "dlq-inspector",
		RetryAttempts:        3,
		RetryDelay:           50 * time.Millisecond,
		Concurrency:          4,
		InflightTimeout:      3 * time.Second,
		ReceiverCloseTimeout: 5 * time.Second,
		ShutdownTimeout:      15 * time.Second, // >= InflightTimeout(3s) + ReceiverCloseTimeout(5s)
		PublishDemo:          true,
	}
}

func main() {
	// CONFIG_FILE 为空时跳过文件、用代码默认值；环境变量 EX_GROUP 等可覆盖。
	cfg, err := config.Load(defaultConfig(), config.WithFile(os.Getenv("CONFIG_FILE")))
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	stats := newStats()

	if err := run(context.Background(), cfg, logger, stats); err != nil {
		logger.Error("exited with error", "err", err)
		os.Exit(1)
	}
	logger.Info("bye")
}

func run(ctx context.Context, cfg Config, logger *slog.Logger, stats *Stats, extraOpts ...igniti.Option) error {
	// 1) 显式共享 Broker：持有 Transport / Dialer，无全局连接池；显式 import 避免与标准库 kafka 混淆。
	broker, err := kafka.NewBroker(cfg.Kafka, kafka.WithLogger(logger))
	if err != nil {
		return err
	}
	// defer 兜底装配中途失败；正常运行时由 WithClosers(broker, pubs) 关闭（Broker.Close 幂等）。
	defer func() { _ = broker.Close(context.Background()) }()

	// 启动前同步探测 broker 连通性：连不上立刻给出清晰报错，而不是等消费组在后台空转。
	pingCtx, cancelPing := context.WithTimeout(ctx, 10*time.Second)
	err = broker.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("kafka ping %v failed（先在本目录执行 docker compose up -d 启动并预建 topic）: %w", cfg.Kafka.Brokers, err)
	}

	// 2) 每个物理 topic 一个 Sender。AllowAutoTopicCreation 保持默认 false：
	// topic 由 docker compose 的 init-topics 服务（或部署流水线）预建，程序自己绝不偷偷建 topic。
	orderSender, err := broker.NewSender(kafka.ProducerConfig{Topic: cfg.OrdersPhysical})
	if err != nil {
		return err
	}
	dlqSender, err := broker.NewSender(kafka.ProducerConfig{Topic: cfg.DLQPhysical}) // DLQ 也是同步确认（默认 RequiredAcks=-1）
	if err != nil {
		return err
	}

	ordersTopic := messaging.NewTopicMapping(logicalOrders, cfg.OrdersPhysical)
	dlqTopic := messaging.NewTopicMapping(logicalDLQ, cfg.DLQPhysical)

	pubs, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
		ordersTopic: orderSender,
		dlqTopic:    dlqSender,
	}, messaging.WithPublisherLogger(logger))
	if err != nil {
		return err // NewPublishers 失败已代关 Sender；defer 的 broker.Close 兜底释放 Transport
	}
	defer func() { _ = pubs.Close(context.Background()) }()

	// 3) 每个物理 topic + Group 一个 Receiver。Group 必须非空（否则构造时直接报 ErrGroupRequired）；
	// 消费者绝不主动建 topic：topic 不存在时会在 TopicReadyTimeout（默认 30s，负数=只探测一次）内有界报错，不永久卡死。
	orderRecv, err := broker.NewReceiver(kafka.ConsumerConfig{
		Topic:       cfg.OrdersPhysical,
		Group:       cfg.Group,
		StartOffset: "earliest",
	})
	if err != nil {
		return err
	}
	dlqRecv, err := broker.NewReceiver(kafka.ConsumerConfig{
		Topic:       cfg.DLQPhysical,
		Group:       cfg.DLQGroup,
		StartOffset: "earliest",
	})
	if err != nil {
		return err
	}

	subs, err := messaging.NewSubscriptions(
		map[messaging.TopicMapping]messaging.Receiver{
			ordersTopic: orderRecv,
			dlqTopic:    dlqRecv,
		},
		messaging.WithSubscriberLogger(logger),
		messaging.WithSubscribeMiddleware(messaging.Retry(cfg.RetryAttempts, cfg.RetryDelay)),
		messaging.WithErrorHandler(messaging.DLQErrorHandler(pubs, "")), // 默认死信逻辑名 = "order.created.DLT"
		messaging.WithReceiverCloseTimeout(cfg.ReceiverCloseTimeout),
	)
	if err != nil {
		return err
	}

	if err := messaging.SubscribeTyped(subs, logicalOrders, func(hctx context.Context, tm *messaging.TypedMessage[OrderCreated]) error {
		attempt := stats.noteAttempt(tm.Payload.OrderID, len(tm.Headers))
		logger.InfoContext(hctx, "kafka order handling",
			"order_id", tm.Payload.OrderID, "attempt", attempt, "partition", tm.Partition, "key", tm.Key)

		switch {
		case tm.Payload.Poison:
			return errors.New("poison order rejected permanently")
		case tm.Payload.Flaky && attempt < 3:
			return fmt.Errorf("temporary downstream timeout (attempt %d)", attempt)
		}
		stats.noteSuccess(tm.Payload.OrderID)
		return nil
	},
		messaging.WithConcurrency(cfg.Concurrency),
		messaging.WithOrdering(messaging.OrderByKey), // 同一 OrderID（Key）哈希落同一分区，同分区串行、跨 worker 并行
		messaging.WithInflightTimeout(cfg.InflightTimeout),
	); err != nil {
		return err
	}

	if err := subs.Subscribe(logicalDLQ, func(hctx context.Context, m *messaging.Message) error {
		d := DeadLetter{
			Key:          m.Key,
			Origin:       m.Header(messaging.HeaderOriginalDestination),
			Reason:       m.Header(messaging.HeaderError),
			SourceHeader: m.Header("source"),
			AttemptCount: stats.attemptCount(m.Key),
		}
		stats.noteDead(d)
		logger.WarnContext(hctx, "kafka DLQ consumed", "key", d.Key, "origin", d.Origin, "reason", d.Reason)
		return nil
	}, messaging.WithInflightTimeout(cfg.InflightTimeout)); err != nil {
		return err
	}

	orderPub, ok := pubs.Get(logicalOrders)
	if !ok {
		return messaging.ErrUnknownTopic
	}

	producer := igniti.Named("demo-producer", igniti.UnitFunc(func(pctx context.Context) error {
		if cfg.PublishDemo {
			// 固定订单 ID 重复运行也没问题：每次发布都是追加到 Kafka 末尾的新消息，
			// 已存在的消费组会从上次提交的位点继续读到这批新消息。
			batch := []OrderCreated{
				{OrderID: "o-ok-1", Amount: 100},
				{OrderID: "o-flaky-1", Amount: 200, Flaky: true},
				{OrderID: "o-ok-2", Amount: 300},
				{OrderID: "o-poison-1", Amount: 400, Poison: true},
				{OrderID: "o-poison-2", Amount: 500, Poison: true},
				{OrderID: "o-ok-3", Amount: 600},
			}
			for _, o := range batch {
				if err := orderPub.MarshalAndPublish(pctx, o,
					messaging.WithKey(o.OrderID), // 同 Key 哈希落同一分区 → OrderByKey 保证同一订单严格按序
					messaging.WithHeader("source", "checkout"),
				); err != nil {
					return err
				}
			}
		}
		logger.Info("demo producer finished (returned nil; subscriptions keep running until Ctrl+C)")
		return nil
	}))

	opts := []igniti.Option{
		igniti.WithLogger(logger),
		igniti.WithShutdownTimeout(cfg.ShutdownTimeout), // >= InflightTimeout + ReceiverCloseTimeout，保证位点来得及 Flush
		// 所有权与关闭顺序（唯一责任）：
		//   - broker（共享 Broker）与 pubs（Sender 集合）都是用户的被动资源 → 放 WithClosers；
		//   - WithClosers 是 LIFO：写 (broker, pubs) → 先 pubs.Close（关 Sender）再 broker.Close（关共享 Transport）；
		//   - Receiver 归 subs 所有：由 runner 在排空完成后统一 Close（含最终位点 Flush + 退组），绝不再单独传进 WithClosers。
		igniti.WithClosers(broker, pubs),
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM),
	}
	opts = append(opts, extraOpts...)
	logger.Info("starting kafka messaging demo; press Ctrl+C to stop gracefully (in-flight handlers finish, then offsets are flushed)")
	return igniti.Run(ctx, []igniti.Unit{igniti.Named("kafka-order-consumer", subs), producer}, opts...)
}
