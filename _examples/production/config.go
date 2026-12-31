package main

import (
	"time"

	driver "github.com/deeplooplabs/igniti/contrib/messaging/kafka"
	ignitisql "github.com/deeplooplabs/igniti/contrib/sql"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
	"github.com/deeplooplabs/igniti/_examples/production/infrastructure/kafka"
	"github.com/deeplooplabs/igniti/_examples/production/interfaces/consumer"
	"github.com/deeplooplabs/igniti/_examples/production/interfaces/rest"
)

// Config 是本服务的全部静态配置：每个适配器只定义并认识自己的配置段，这里把它们拼成一份。
// 适配器不 import 本包——组合根依赖它们，它们不依赖组合根。装配时 Wire 按字段把各段切给对应适配器。
type Config struct {
	HTTP     rest.Config      `yaml:"http"`
	Postgres ignitisql.Config `yaml:"postgres"`
	Kafka    kafka.Endpoints  `yaml:"kafka"`
	Outbox   outbox.Config    `yaml:"outbox"`
	Consumer consumer.Config  `yaml:"consumer"`
	// ShutdownTimeout 是停止阶段（各 unit 的 Down 并发执行）的共享预算；0 表示 igniti 默认（10s）。
	// 要盖得住消费端的收尾：≥ Consumer.InflightTimeout（排空在途消息）
	// + messaging.DefaultReceiverCloseTimeout（关 Receiver 并提交位点）。
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout" env:"SHUTDOWN_TIMEOUT"`
}

// Default 返回“clone 即跑”的默认配置，对应本目录 docker-compose.yaml 里的 PostgreSQL 与 Kafka。
// 用 config.Load(Default(), ...) 作为合并的起点。
func Default() Config {
	const (
		brokers  = "127.0.0.1:19093"
		clientID = "igniti-example-production"
	)
	cluster := driver.Config{Brokers: []string{brokers}, ClientID: clientID}
	return Config{
		HTTP: rest.Config{Addr: "127.0.0.1:18090"},
		Postgres: ignitisql.Config{
			Driver:          "pgx",
			DSN:             "postgres://igniti:igniti@127.0.0.1:15432/igniti?sslmode=disable",
			MaxOpenConns:    10,
			MaxIdleConns:    5,
			ConnMaxLifetime: 30 * time.Minute,
		},
		// 两个端点在同一个集群上（brokers 相同 → 共享一份连接）。键是逻辑 topic 名：
		// 订单事件发到 orders-v1；处理失败的消息发到 consumer.DeadLetterTopic，即 orders-dlt-v1。
		Kafka: kafka.Endpoints{
			order.CreatedEventName: {
				Config:   cluster,
				Topic:    "orders-v1",
				Producer: &driver.ProducerConfig{},
				Consumer: &driver.ConsumerConfig{Group: "order-worker"},
			},
			consumer.DeadLetterTopic: {
				Config:   cluster,
				Topic:    "orders-dlt-v1",
				Producer: &driver.ProducerConfig{},
				Consumer: &driver.ConsumerConfig{Group: "dlq-inspector"},
			},
		},
		Outbox: outbox.Config{Interval: outbox.DefaultInterval, Batch: outbox.DefaultBatch},
		Consumer: consumer.Config{
			RetryAttempts:   3,
			RetryDelay:      50 * time.Millisecond,
			Concurrency:     4,
			InflightTimeout: 5 * time.Second,
		},
		// 停机预算公式：排空窗口 5s + 关 Receiver 并提交位点 10s ≤ 20s，留有余量。
		ShutdownTimeout: 20 * time.Second,
	}
}
