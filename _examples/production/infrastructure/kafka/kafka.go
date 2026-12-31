// Package kafka 是本服务连接 Kafka 的出站适配器：把配置里的命名端点变成集群连接（Brokers）、
// 发布端（*messaging.Publishers）与接收句柄，并实现应用层的 outbox.Publisher 端口。
//
// 分工：连接、句柄与所有权在这里；消息语义（订阅、重试、死信）在 interfaces/consumer；
// 物理 topic 名只出现在配置里，代码各处只用逻辑名。
//
// 所有权：
//   - Brokers 拥有各集群连接，并兜底关闭由它派生、仍存活的全部 Sender / Receiver；
//   - Publishers 拥有 Sender；Receiver 创建后交给 interfaces/consumer，由 Subscriptions 接管。
//
// 每个拥有资源的 provider 都返回 Wire cleanup，装配中途失败时逆序释放；正常关停时
// Publishers 与 Brokers 另由组合根登记为 igniti 的 closer（带预算、按顺序）。两条路径调用的
// 都是同一个幂等的 Close，重复调用无害。
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/wire"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/contrib/messaging"
	driver "github.com/deeplooplabs/igniti/contrib/messaging/kafka"
)

// ProviderSet 贡献集群连接、发布端、接收句柄，以及实现 outbox.Publisher 的事件出口。
// 接口绑定写在这里：实现依赖应用层定义的端口，组合根不需要认识具体类型。
var ProviderSet = wire.NewSet(
	Open,
	NewPublishers,
	NewReceivers,
	NewEventPublisher,
	wire.Bind(new(outbox.Publisher), new(*EventPublisher)),
)

// pingTimeout 是启动期逐个集群确认连通的总预算。
const pingTimeout = 10 * time.Second

// Brokers 是按命名端点建立的一组集群连接：brokers 相同的端点共享一个 driver.Broker
// （一个集群一份 Transport）。它是被动资源而不是 unit：Ping 给健康探针用，Close 交给 WithClosers。
type Brokers struct {
	endpoints []endpoint // 按逻辑名排序，遍历顺序确定
	clusters  []*cluster
}

// cluster 是一个 Kafka 集群连接，由引用它的全部端点共享。
type cluster struct {
	cfg    driver.Config
	broker *driver.Broker
}

// endpoint 是解析后的一个命名端点：逻辑名 → 物理 topic，以及它在哪个集群上收发。
type endpoint struct {
	mapping  messaging.TopicMapping
	cluster  *cluster
	producer *driver.ProducerConfig // nil：该端点不生产
	consumer *driver.ConsumerConfig // nil：该端点不消费
}

// Open 校验端点配置、为每个集群建连接，并逐个 Ping 确认连通与认证握手——启动期就
// 知道集群够不够得着，而不是等服务空转。物理 topic 由运维预建，消费侧在驱动的
// TopicReadyTimeout 内有界等待。任何一个集群连不上都当场失败，并关掉已建的连接。
func Open(ctx context.Context, eps Endpoints, logger *slog.Logger) (*Brokers, func(), error) {
	endpoints, clusters, err := plan(eps)
	if err != nil {
		return nil, nil, err
	}

	bs := &Brokers{endpoints: endpoints, clusters: clusters}
	cleanup := func() { _ = bs.Close(context.Background()) }
	for _, c := range clusters {
		// NewBroker 只校验配置、不建连接。
		b, err := driver.NewBroker(c.cfg, driver.WithLogger(logger))
		if err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("kafka: brokers %v: %w", c.cfg.Brokers, err)
		}
		c.broker = b
	}

	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	err = bs.Ping(pingCtx)
	cancel()
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return bs, cleanup, nil
}

// Ping 检查全部集群的连通性与认证握手；任一失败即失败（readiness 保守）。
// 装配点把它注册成健康检查项。
func (bs *Brokers) Ping(ctx context.Context) error {
	var errs []error
	for _, c := range bs.clusters {
		if err := c.broker.Ping(ctx); err != nil {
			errs = append(errs, fmt.Errorf("kafka: ping %v: %w", c.cfg.Brokers, err))
		}
	}
	return errors.Join(errs...)
}

// Close 逆序关闭各集群连接，以及由它们派生、仍存活的句柄。
// 幂等：Wire 的 cleanup 链与 WithClosers 都会调用，实际只关一次。
func (bs *Brokers) Close(ctx context.Context) error {
	if bs == nil {
		return nil
	}
	var errs []error
	for i := len(bs.clusters) - 1; i >= 0; i-- {
		// Open 中途失败时，排在失败集群之后的连接还没建出来。
		if c := bs.clusters[i]; c.broker != nil {
			if err := c.broker.Close(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
