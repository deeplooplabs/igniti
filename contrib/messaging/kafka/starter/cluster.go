package kafkastarter

import (
	"context"
	"log/slog"

	"github.com/deeplooplabs/orbit/contrib/messaging"
	"github.com/deeplooplabs/orbit/contrib/messaging/kafka"
)

// cluster 是 Build 对"一个 Kafka 集群"的全部需求。*kafka.Broker 本来就满足这些方法，只是它的
// NewSender / NewReceiver 返回具体类型，测试里替换不了——所以包一层：生产代码固定走 openCluster
// 的真实实现，测试把它换成基于 contrib/messaging/memory 的假集群。
//
// Close 连带关掉这个集群派生的、还活着的 Sender / Receiver（Run 之前就回滚时，订阅器还没来得及关它们），
// 并且可以重复调用。
type cluster interface {
	Ping(ctx context.Context) error
	NewSender(cfg kafka.ProducerConfig) (messaging.Sender, error)
	NewReceiver(cfg kafka.ConsumerConfig) (messaging.Receiver, error)
	Close(ctx context.Context) error
}

// openCluster 按连接配置建一个集群连接。kafka.NewBroker 只校验配置、不建连接。
//
// 测试接缝：本包的测试会替换它，替换期间不要并发跑其他用例。
var openCluster = openBrokerCluster

func openBrokerCluster(cfg kafka.Config, logger *slog.Logger) (cluster, error) {
	b, err := kafka.NewBroker(cfg, kafka.WithLogger(logger))
	if err != nil {
		return nil, err
	}
	return brokerCluster{b}, nil
}

// brokerCluster 把 *kafka.Broker 适配成 cluster。
type brokerCluster struct{ b *kafka.Broker }

func (c brokerCluster) Ping(ctx context.Context) error { return c.b.Ping(ctx) }

func (c brokerCluster) NewSender(cfg kafka.ProducerConfig) (messaging.Sender, error) {
	s, err := c.b.NewSender(cfg)
	if err != nil {
		return nil, err // 别把类型化了的 nil 指针装进接口返回
	}
	return s, nil
}

func (c brokerCluster) NewReceiver(cfg kafka.ConsumerConfig) (messaging.Receiver, error) {
	r, err := c.b.NewReceiver(cfg)
	if err != nil {
		return nil, err
	}
	return r, nil
}

func (c brokerCluster) Close(ctx context.Context) error { return c.b.Close(ctx) }
