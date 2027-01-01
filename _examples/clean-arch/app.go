package main

import (
	"context"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/builtin/clock"
	kafkastarter "github.com/deeplooplabs/orbit/contrib/messaging/kafka/starter"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
	"github.com/deeplooplabs/orbit/contrib/start"
	webstarter "github.com/deeplooplabs/orbit/contrib/web/starter"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/consumer"
)

// deps 是注入器的产物：依赖图造出来的句柄。它是纯数据，没有方法——没有人从这里“解析”依赖。
//
// 装配点真正用到的只有 Boot 与 Web（启动日志要打业务端口的地址）。另两个句柄在这里，是因为
// 它们的构造函数有副作用：Relay 表示 outbox relay 已经登记成 unit，Handlers 表示订阅 handler
// 已经挂上——Wire 只构造返回值被用到的 provider，不引用它们，构造函数就不会被调用。
type deps struct {
	// Boot 是装配层。它是第一个字段：Wire 按字段顺序构造依赖，Bootstrap 因此最先建、最后回滚。
	Boot *start.Bootstrap
	// Web 是业务端口（Build 之后 Addr 可用）。
	Web *webstarter.Server
	// Relay 表示 outbox relay 已经登记成 unit。
	Relay *relayUnit
	// Handlers 表示订阅 handler 已经挂到 Kafka starter 上。
	Handlers *consumer.Handlers
}

// relayUnit 是 outbox relay 在依赖图里的句柄：构造它就是把 relay 登记成 unit。它自己没有行为。
type relayUnit struct{}

// newRelayUnit 把 relay 登记给装配层。应用层不 import orbit——outbox.Relay 只是带 Run 方法的
// 普通对象，包成 unit 是组合根的事。relay 的时间端口由应用层自己定义（outbox.Clock），
// orbit 的 clock.Real 正好满足它；测试里换成 clock.NewFake 就能确定性驱动轮询。
func newRelayUnit(boot *start.Bootstrap, relay *outbox.Relay) (*relayUnit, error) {
	if err := boot.Unit("outbox-relay", orbit.UnitFunc(relay.Run)); err != nil { // 轮询循环：ctx 取消即退出
		return nil, err
	}
	return &relayUnit{}, nil
}

// newOutboxClock 给 outbox relay 提供真实时钟。
func newOutboxClock() outbox.Clock { return clock.Real() }

// startOptions 声明不需要业务产物的 starter，与手工装配的 start.With 是同一行代码；
// 书写顺序就是启用顺序。数据库与 Kafka 的连接、Ping、健康检查、消费 unit 都由它们各自登记。
// HTTP 要业务产出的根 handler，所以不在这里：它在图里经 webstarter.Provide 启用。
func startOptions() []start.Option {
	return []start.Option{start.With(
		sqlstarter.Starter,
		kafkastarter.Starter,
	)}
}

// run 是装配点，三步：让 Wire 造依赖图 → 把注入器的 cleanup 交给 Bootstrap → Run。
//
// 没有一行“建日志器、建 Health、挑内核选项、排 closer 顺序”：日志、健康注册表与四个关停预算
// 来自配置的 orbit 段；探针、unit、收尾由各 starter 与 provider 在构造时登记进 Bootstrap。
// 摘流同理：本示例没有接入服务发现，所以没有登记 drain 动作；接入时由提供注册中心的 provider
// 调 boot.Drain 登记一行。
func run(ctx context.Context, cfg Config, opts ...orbit.Option) error {
	d, cleanup, err := initialize(ctx, cfg)
	if err != nil {
		// 生成物已经按构造的逆序回滚了图里建好的资源；start.New 的 cleanup 在链的最末，
		// 所以 Bootstrap 里登记的 starter 资源（连接池、集群连接）也一并回滚了。
		return err
	}
	// 注入器的 cleanup 进 Bootstrap 的收尾表。图里现在只有 start.New 的 cleanup（装配失败时的回滚），
	// 登记它是为了守住约定：以后哪个业务 provider 返回了 (T, func(), error)，它的收尾自动进关停阶段、
	// 排在全部 starter 资源之前。登记之后不要再 defer cleanup()，那会把它执行两遍。
	if err := d.Boot.Cleanup(cleanup); err != nil {
		cleanup()
		return err
	}
	d.Boot.Logger().Info("service starting", "http_addr", d.Web.Addr())
	// opts 排在 Bootstrap 给内核的选项之后，可以覆盖（测试里传 orbit.WithSignals() 关掉信号监听）。
	return d.Boot.Run(opts...)
}
