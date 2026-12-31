package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"syscall"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/builtin/clock"
	orbithttp "github.com/deeplooplabs/orbit/contrib/builtin/http"
	"github.com/deeplooplabs/orbit/contrib/messaging"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/kafka"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/postgres"
)

// deps 是注入器的产物：依赖图造出来的 units，以及装配点要用的句柄。
//
// 它是纯数据，没有方法——没有人从这里“解析”依赖。装配点需要连接池与集群连接（探针）、
// Publishers 与集群连接（关停）、监听（启动日志），所以它们在这里；其余依赖只存在于图里。
type deps struct {
	health     *orbit.Health
	units      []orbit.Unit
	ln         net.Listener
	db         *postgres.DB
	publishers *messaging.Publishers
	brokers    *kafka.Brokers
}

// newUnits 是普通 provider：各适配器贡献的 unit 在这里显式列出。Wire 不能聚合同类型的
// 多个 provider，orbit 也不用命名函数类型去绕——装配这一步就是手写一个切片。
func newUnits(ln net.Listener, srv *http.Server, relay *outbox.Relay, subs *messaging.Subscriptions) []orbit.Unit {
	return []orbit.Unit{
		orbit.Named("http-api", orbithttp.New(srv, ln)),
		orbit.Named("outbox-relay", orbit.UnitFunc(relay.Run)), // 轮询循环：ctx 取消即退出
		orbit.Named("order-consumer", subs),                    // Subscriptions 本身实现 Up / Down
	}
}

// newOutboxClock 给 outbox relay 提供真实时钟。relay 的时间端口由应用层自己定义（outbox.Clock），
// orbit 的 clock.Real 正好满足它；测试里换成 clock.NewFake 就能确定性驱动轮询。
func newOutboxClock() outbox.Clock { return clock.Real() }

// run 是装配点：先用 Wire 造依赖，再把跨切面的三件事在一个调用点显式列出，最后交给 orbit.Run。
//
//  1. 探针：每个外部依赖一个显式的检查项，适配器自己不注册探针；
//  2. 摘流：本示例没有接入服务发现，所以没有 WithDrain；接入时在这里写一行；
//  3. 关停：units 并发停 → closers 逆序关（见 shutdownClosers）
//     → Run 返回后 Wire 的 cleanup 链逆序关闭连接池与监听。
func run(ctx context.Context, cfg Config, logger *slog.Logger, opts ...orbit.Option) error {
	d, cleanup, err := build(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer cleanup() // Wire 的 cleanup 链天然 LIFO，与构造顺序严格相反

	if err := errors.Join(
		d.health.Register("postgres", d.db.Ping),
		d.health.Register("kafka", d.brokers.Ping),
	); err != nil {
		return err
	}
	logger.Info("service starting", "http_addr", d.ln.Addr().String())

	options := []orbit.Option{
		orbit.WithLogger(logger),
		orbit.WithSignals(os.Interrupt, syscall.SIGTERM), // 显式声明监听的信号
		orbit.WithHealth(d.health),                       // Run 负责推进健康状态；readiness 依赖它
		orbit.WithClosers(shutdownClosers(d.brokers, d.publishers)...),
	}
	if cfg.ShutdownTimeout > 0 {
		options = append(options, orbit.WithShutdownTimeout(cfg.ShutdownTimeout))
	}
	// opts 放最后：测试或上层可以覆盖上面的选项（例如传 orbit.WithSignals() 关闭信号监听）。
	options = append(options, opts...)
	return orbit.Run(ctx, d.units, options...)
}

// shutdownClosers 返回要进关停阶段的 closer，按登记顺序。orbit.Run 按登记的逆序关闭它们（后登记的先关），
// 所以实际顺序是 Publishers → 集群连接：Sender 的关闭错误由它的所有者（Publishers）上报，
// 集群连接随后兜底关掉仍存活的句柄。反过来登记的话，集群连接会先把 Sender 关掉并拿走它们的关闭错误，
// Publishers 再关时只会返回 nil。
func shutdownClosers(brokers, publishers orbit.Closer) []orbit.Closer {
	return []orbit.Closer{brokers, publishers}
}
