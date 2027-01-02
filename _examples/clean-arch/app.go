package main

import (
	"context"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/builtin/clock"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	kafkastart "github.com/deeplooplabs/orbit/contrib/messaging/kafka/start"
	sqlstart "github.com/deeplooplabs/orbit/contrib/sql/start"
	"github.com/deeplooplabs/orbit/contrib/start"
	webstart "github.com/deeplooplabs/orbit/contrib/web/start"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/orderapp"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/kafka"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/postgres"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/consumer"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/rest"
)

// newPublishers 把 Kafka starter 的发布器集合取出来给出站适配器：只要发布功能的适配器
// 不必见到 *kafkastart.Kafka——它比发布器集合大得多（还有订阅器与集群连接）。
func newPublishers(k *kafkastart.Kafka) *messaging.Publishers { return k.Publishers() }

// newOutboxClock 给 outbox relay 提供真实时钟。
func newOutboxClock() outbox.Clock { return clock.Real() }

// newRelayUnit 把 relay 登记成 unit：构造它就是登记，不需要谁再引用它的产物——
// 容器调用每个登记的 provider。应用层不 import orbit——outbox.Relay 只是带 Run 方法的
// 普通对象，包成 unit 是组合根的事。relay 的时间端口由应用层自己定义（outbox.Clock），
// orbit 的 clock.Real 正好满足它；测试里换成 clock.NewFake 就能确定性驱动轮询。
func newRelayUnit(boot *start.Bootstrap, relay *outbox.Relay) error {
	// 轮询循环：ctx 取消即退出。
	return boot.Unit("outbox-relay", orbit.UnitFunc(relay.Run))
}

// run 是装配点，两步：登记 provider → Run。
//
// 没有一行“建日志器、建 Health、挑内核选项、排 closer 顺序”：日志、健康注册表与四个关停预算
// 来自配置的 orbit 段；探针、unit、收尾由各 starter 与 provider 在构造时登记进 Bootstrap。
// 调用顺序由依赖关系决定——postgres.Open 要 sql starter 的连接池，outbox.NewRelay 要它两个端口
// 的实现（由容器按唯一实现绑定），rest.Handler 要应用服务，webstart.New 要 rest.Handler 的根 handler。
// 摘流同理：本示例没有接入服务发现，所以没有登记 drain 动作；接入时由提供注册中心的 provider
// 调 boot.Drain 登记一行。
func run(ctx context.Context, cfg Config, opts ...orbit.Option) error {
	boot, abort, err := start.New(ctx, cfg, start.Provide(
		// starter：连接、监听、探针与消费 unit 都由它们按配置登记。
		sqlstart.New,   // 数据库连接池：启动期 Ping、db.main 健康检查、关停都在它那里
		kafkastart.New, // Kafka：连接、发布器、订阅器与消费 unit
		webstart.New,   // HTTP：根 handler 来自 rest.Handler，往下
		// 基础设施层：实现端口，只拿 starter 的产物。
		postgres.Open,               // 取出连接池并执行幂等迁移：启动期就知道数据库够不够用
		postgres.NewOrderRepository, // 订单仓储；order.Repository 端口由容器按唯一实现绑定
		postgres.NewOutbox,          // outbox 存储；outbox.Store 同上
		newPublishers,               // 发布器集合：出站适配器不依赖整个 *kafkastart.Kafka
		kafka.NewEventPublisher,     // 事件出口；outbox.Publisher 端口由容器按唯一实现绑定
		// 应用层：普通构造函数。
		newOutboxClock, // relay 的时间端口：组合根给真实时钟，测试换 clock.Fake
		orderapp.NewService,
		outbox.NewRelay, // 轮询参数（outbox.Config）由容器按类型在整份配置里找到
		// 接口层：把进来的请求接到应用服务上。
		rest.Handler, // 业务路由的根 handler
		newRelayUnit, // outbox relay 登记成 unit：轮询循环跟着 Run 起停
		consumer.New, // 事件消费：把 handler 挂到 Kafka starter 的产物上
	))
	if err != nil {
		// 任何一个 provider 失败，New 已经把建好的资源逆序回滚完。
		return err
	}
	defer abort()
	boot.Logger().Info("service starting", "http_addr", start.Resolve[*webstart.Server](boot).Addr())
	// opts 排在 Bootstrap 给内核的选项之后，可以覆盖（测试里传 orbit.WithSignals() 关掉信号监听）。
	return boot.Run(opts...)
}
