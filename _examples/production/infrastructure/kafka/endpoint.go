package kafka

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/deeplooplabs/igniti/contrib/messaging"
	driver "github.com/deeplooplabs/igniti/contrib/messaging/kafka"
)

// Endpoint 是配置里的一个命名端点（yaml：kafka.<逻辑 topic 名>）。
//
// 字段全部沿用驱动的原生配置，不另造一层映射：
//   - 内嵌的 driver.Config（brokers / client_id / sasl / tls / dial_timeout）在 yaml 里内联到端点层级；
//   - topic 是这个逻辑名对应的物理 topic，端点上只写一次；
//   - producer / consumer 就是 driver.ProducerConfig / driver.ConsumerConfig，按需至少配其一，
//     零值字段取驱动默认值。
type Endpoint struct {
	driver.Config `yaml:",inline"`
	Topic         string                 `yaml:"topic"`
	Producer      *driver.ProducerConfig `yaml:"producer,omitempty"`
	Consumer      *driver.ConsumerConfig `yaml:"consumer,omitempty"`
}

// Endpoints 是命名端点表（yaml：kafka），键是逻辑 topic 名——领域事件名、outbox 行、
// 订阅引用的都是它。
type Endpoints map[string]Endpoint

// plan 校验命名端点并解析出端点列表与集群列表。两者顺序都由逻辑名决定：遍历与报错顺序
// 稳定；同一集群的连接配置取逻辑名排序后第一个引用它的端点（其余端点必须与它一致）。
func plan(eps Endpoints) ([]endpoint, []*cluster, error) {
	if len(eps) == 0 {
		return nil, nil, errors.New("kafka: at least one endpoint is required")
	}
	byCluster := map[string]*cluster{}
	var endpoints []endpoint
	var clusters []*cluster
	for _, name := range slices.Sorted(maps.Keys(eps)) {
		ep := eps[name]
		if err := validateEndpoint(name, ep); err != nil {
			return nil, nil, err
		}

		key := clusterKey(ep.Brokers)
		c, shared := byCluster[key]
		switch {
		case !shared:
			c = &cluster{cfg: ep.Config}
			byCluster[key] = c
			clusters = append(clusters, c)
		case !sameConnection(c.cfg, ep.Config):
			return nil, nil, fmt.Errorf(
				"kafka.%s: connection config differs from the first endpoint on brokers %v; endpoints sharing a cluster must share one connection config",
				name, ep.Brokers)
		}
		endpoints = append(endpoints, endpoint{
			mapping:  messaging.NewTopicMapping(name, ep.Topic),
			cluster:  c,
			producer: ep.Producer,
			consumer: ep.Consumer,
		})
	}
	return endpoints, clusters, nil
}

// validateEndpoint 只管端点级规则；producer / consumer 块里的字段由驱动在
// NewSender / NewReceiver 时校验。
func validateEndpoint(name string, ep Endpoint) error {
	switch {
	case ep.Topic == "":
		return fmt.Errorf("kafka.%s: topic is required", name)
	case ep.Producer == nil && ep.Consumer == nil:
		return fmt.Errorf("kafka.%s: producer or consumer must be set", name)
	}
	// 端点级的 topic 是物理 topic 名的唯一来源；块里再写 topic 时必须与它一致。
	if p := ep.Producer; p != nil && p.Topic != "" && p.Topic != ep.Topic {
		return fmt.Errorf("kafka.%s: producer.topic %q does not match topic %q", name, p.Topic, ep.Topic)
	}
	if c := ep.Consumer; c != nil && c.Topic != "" && c.Topic != ep.Topic {
		return fmt.Errorf("kafka.%s: consumer.topic %q does not match topic %q", name, c.Topic, ep.Topic)
	}
	return nil
}

// clusterKey 把 brokers 列表归一化（排序、去重后拼接）作为“同一集群”的判定键。
func clusterKey(brokers []string) string {
	return strings.Join(slices.Compact(slices.Sorted(slices.Values(brokers))), ",")
}

// sameConnection 判断两个端点的连接与认证配置是否一致；brokers 的书写顺序不算差异。
func sameConnection(a, b driver.Config) bool {
	a.Brokers, b.Brokers = nil, nil
	return reflect.DeepEqual(a, b)
}

// producerConfig 返回填好物理 topic 的生产者配置。
func (e endpoint) producerConfig() driver.ProducerConfig {
	cfg := *e.producer
	cfg.Topic = e.mapping.Physical()
	return cfg
}

// consumerConfig 返回填好物理 topic 的消费者配置。
func (e endpoint) consumerConfig() driver.ConsumerConfig {
	cfg := *e.consumer
	cfg.Topic = e.mapping.Physical()
	return cfg
}
