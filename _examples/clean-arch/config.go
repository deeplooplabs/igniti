package main

import (
	"time"

	"github.com/deeplooplabs/orbit/contrib/messaging"
	driver "github.com/deeplooplabs/orbit/contrib/messaging/kafka"
	kafkastarter "github.com/deeplooplabs/orbit/contrib/messaging/kafka/starter"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
	"github.com/deeplooplabs/orbit/contrib/start"
	webstarter "github.com/deeplooplabs/orbit/contrib/web/starter"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/domain/order"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/consumer"
)

// Config 是本服务的全部静态配置：orbit 段交给装配层，应用自己的段（outbox）与它并列。
//
// 整份配置交给 start.New：装配层在里面按类型找到 start.Config 与各 starter 的配置段，应用不必指出
// 每一段在哪一层。适配器不 import 本包——组合根依赖它们，它们不依赖组合根；它们只拿到 starter 的产物，
// 不认识任何配置段（outbox relay 是唯一例外：轮询参数是应用层自己的配置，由 wire.FieldsOf 切给它）。
//
// 结构体就是配置文件的形状：本目录的 config.yaml 与 Default() 逐字段相同，有测试盯着两边一起改。
type Config struct {
	// Orbit 是 orbit 的配置段：装配层与各 starter 的段都在这里。
	Orbit Orbit `yaml:"orbit"`
	// Outbox 是应用层自己的配置段：outbox relay 的轮询参数。
	Outbox outbox.Config `yaml:"outbox"`
}

// Orbit 对应 YAML 的 orbit 段。start.Config 内嵌（yaml:",inline"）：logging / health / 四个关停预算
// 直接写在 orbit 下，与各 starter 的段平级。
type Orbit struct {
	start.Config `yaml:",inline"`
	Data         Data      `yaml:"data"`
	Server       Server    `yaml:"server"`
	Messaging    Messaging `yaml:"messaging"`
}

// Data 对应 orbit.data。
type Data struct {
	// Database 对应 orbit.data.database：键是库名，由应用自定，基础设施层按它取库。
	Database sqlstarter.Config `yaml:"database"`
}

// Server 对应 orbit.server。
type Server struct {
	// HTTP 对应 orbit.server.http。
	HTTP webstarter.Config `yaml:"http"`
}

// Messaging 对应 orbit.messaging。
type Messaging struct {
	// Kafka 对应 orbit.messaging.kafka：键是逻辑 topic 名，领域事件名、outbox 行、订阅引用的都是它。
	Kafka kafkastarter.Config `yaml:"kafka"`
}

// Default 返回“clone 即跑”的默认配置，对应本目录 docker-compose.yaml 里的 PostgreSQL 与 Kafka。
// 用 config.Load(Default(), ...) 作为合并的起点。
func Default() Config {
	const (
		brokers  = "127.0.0.1:19093"
		clientID = "orbit-example-clean-arch"
	)
	cluster := driver.Config{Brokers: []string{brokers}, ClientID: clientID}
	return Config{
		Orbit: Orbit{
			Config: start.Config{
				Logging: start.LoggingConfig{Level: "info", Format: start.FormatText},
				Health:  start.HealthConfig{CheckTimeout: 2 * time.Second},
				// 本示例没有摘流动作（没有接入服务发现），drain_timeout 取 0：摘流后不等待。
				DrainTimeout:     0,
				DrainFuncTimeout: 3 * time.Second,
				// 停机预算公式：排空窗口 5s + 关 Receiver 并提交位点 10s ≤ 20s，留有余量。
				// orbit.shutdown_timeout 盖不住消费端的排空预算时，kafkastarter 在启动时告警。
				ShutdownTimeout: 20 * time.Second,
				CloseTimeout:    5 * time.Second,
			},
			Data: Data{
				// 一个库。连接池由 sql starter 打开：启动期 Ping、db.main 健康检查、关停时关闭都在它那里。
				Database: sqlstarter.Config{
					"main": {
						Driver: "pgx",
						DSN:    "postgres://orbit:orbit@127.0.0.1:15432/orbit?sslmode=disable",
						Pool:   sqlstarter.Pool{MaxOpenConns: 10, MaxIdleConns: 5, ConnMaxLifetime: 30 * time.Minute},
					},
				},
			},
			Server: Server{
				// 监听、探针与中间件链由 web starter 按这一段配置。
				HTTP: webstarter.Config{
					Addr: "127.0.0.1:18090",
					Middlewares: []webstarter.Middleware{
						{RequestID: true},
						{AccessLog: true},
						{Recover: true},
						{MaxBody: &webstarter.MaxBodyConfig{Limit: 1 << 10}}, // 请求体只有一个小 JSON，再大就是打错门了
					},
				},
			},
			Messaging: Messaging{
				// 两个端点在同一个集群上（brokers 相同 → 共享一份连接）。键是逻辑 topic 名：
				// 订单事件发到 orders-v1；处理失败的消息发到 consumer.DeadLetterTopic，即 orders-dlt-v1。
				// 连接、发布器、订阅器与消费 unit 由 kafka starter 按这一段建；handler 由 interfaces/consumer 挂。
				Kafka: kafkastarter.Config{
					order.CreatedEventName: {
						Config:   cluster,
						Topic:    "orders-v1",
						Producer: &driver.ProducerConfig{},
						Consumer: &kafkastarter.Subscription{
							ConsumerConfig: driver.ConsumerConfig{Group: "order-worker"},
							// 消息处理语义与驱动的消费参数写在同一个块里。
							Concurrency:     4,                             // 不同订单之间并发
							Ordering:        messaging.OrderByKey.String(), // 同一订单的事件按 key 保序
							InflightTimeout: 5 * time.Second,               // 关停时等在途消息处理完的排空窗口
							Retry:           &kafkastarter.RetryConfig{Attempts: 3, Delay: 50 * time.Millisecond},
							DeadLetter:      consumer.DeadLetterTopic, // 重试耗尽的消息转投到它
						},
					},
					consumer.DeadLetterTopic: {
						Config:   cluster,
						Topic:    "orders-dlt-v1",
						Producer: &driver.ProducerConfig{}, // 收死信
						Consumer: &kafkastarter.Subscription{
							ConsumerConfig:  driver.ConsumerConfig{Group: "dlq-inspector"}, // 巡检死信：只记录，不自动重投
							InflightTimeout: 5 * time.Second,                               // 排空预算要落在 shutdown_timeout 之内，取默认值（30s）就超了
						},
					},
				},
			},
		},
		Outbox: outbox.Config{Interval: outbox.DefaultInterval, Batch: outbox.DefaultBatch},
	}
}
