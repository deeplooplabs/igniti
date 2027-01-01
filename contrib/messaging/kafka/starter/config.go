package kafkastarter

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/deeplooplabs/orbit/contrib/messaging"
	"github.com/deeplooplabs/orbit/contrib/messaging/kafka"
)

// Config 是 Kafka 配置段（习惯上放在 orbit.messaging.kafka）：键是逻辑 topic 名，由应用自定，
// 发布与订阅都用它。一段都不写（nil 或空映射）表示本进程不用 Kafka：Build 什么都不做。
type Config map[string]Endpoint

// Endpoint 是一个逻辑 topic 的配置：它在哪个集群上、对应哪个物理 topic、本进程往它生产还是订阅它。
// 字段沿用驱动的配置类型，不另造一层映射：连接参数与生产参数都是 contrib/messaging/kafka 的。
type Endpoint struct {
	// Config 是集群连接配置，在 YAML 里内联到端点下：brokers、client_id、sasl、tls、dial_timeout。
	// brokers 相同的端点共享一个集群连接，它们的其余连接配置必须一致。
	kafka.Config `yaml:",inline"`
	// Topic 是逻辑名对应的物理 topic，必填：线上的名字只出现在配置里，代码各处只用逻辑名。
	Topic string `yaml:"topic" json:"topic"`
	// Producer 非 nil 表示本进程往这个 topic 发布，块里写驱动的生产参数；写成 producer: {} 即全部取默认值。
	Producer *kafka.ProducerConfig `yaml:"producer,omitempty" json:"producer,omitempty"`
	// Consumer 非 nil 表示本进程订阅这个 topic。
	Consumer *Subscription `yaml:"consumer,omitempty" json:"consumer,omitempty"`
}

// Subscription 是端点的 consumer 块：驱动的消费参数与消息处理语义写在一起，键不重复。
// 处理语义的字段留空（零值）一律表示"不设，取 contrib/messaging 的默认行为"。
type Subscription struct {
	// ConsumerConfig 是驱动的消费参数，在 YAML 里内联到 consumer 下；group 必填，
	// start_offset、session_timeout 这些留空取驱动的默认值。
	kafka.ConsumerConfig `yaml:",inline"`
	// Concurrency 是这条订阅的并发处理数，默认 1。
	Concurrency int `yaml:"concurrency" json:"concurrency"`
	// Ordering 是顺序模式：auto（默认）、key、partition。
	Ordering string `yaml:"ordering" json:"ordering"`
	// AckMode 是确认模式：auto（默认，handler 成功即确认）、manual（handler 自己调 Message.Ack）。
	AckMode string `yaml:"ack_mode" json:"ack_mode"`
	// InflightTimeout 是关停时等在途 handler 的排空窗口，默认 30s。
	// orbit.shutdown_timeout 要盖得住它加上关闭 Receiver 的时间，盖不住时 Build 告警。
	InflightTimeout time.Duration `yaml:"inflight_timeout" json:"inflight_timeout"`
	// Buffer 是每个 worker 的排队缓冲条数，默认 0（不预取，直接背压到驱动）。
	Buffer int `yaml:"buffer" json:"buffer"`
	// Retry 非 nil 时给这条订阅挂上 contrib/messaging 的重试中间件。
	Retry *RetryConfig `yaml:"retry,omitempty" json:"retry,omitempty"`
	// DeadLetter 是死信的逻辑 topic 名：handler 处理失败的消息转投到它，投递成功后原消息才算处理完。
	// 留空表示不转死信，处理失败时这条订阅以失败退出（contrib/messaging 的默认行为）。
	// 它必须指向一个带 producer 的端点，且不能指向本端点。
	DeadLetter string `yaml:"dead_letter" json:"dead_letter"`
}

// RetryConfig 是单条消息的重试参数。
type RetryConfig struct {
	// Attempts 是最大尝试次数（含首次），小于 1 等于不重试。
	Attempts int `yaml:"attempts" json:"attempts"`
	// Delay 是两次尝试之间的等待，0 表示不等待。
	Delay time.Duration `yaml:"delay" json:"delay"`
}

// endpoint 是规整后的一个端点。
type endpoint struct {
	mapping         messaging.TopicMapping      // 逻辑名 → 物理名
	cluster         *clusterPlan                // 所在集群
	producer        *kafka.ProducerConfig       // nil：不生产
	consumer        *kafka.ConsumerConfig       // nil：不消费；Topic 已填成物理名
	options         []messaging.SubscribeOption // consumer 块推出的订阅选项
	inflightTimeout time.Duration               // 排空窗口：配置值，未配置时是核心的默认值
	deadLetter      string                      // 死信逻辑名；空表示不转死信
}

// clusterPlan 是一组共享连接的端点所在的集群。
type clusterPlan struct {
	key    string // 规范化后的 brokers：日志、报错与排序都用它
	cfg    kafka.Config
	first  string  // 这个集群上按逻辑名排第一个的端点：连接配置的错归到它名下
	handle cluster // Build 之后：集群连接
}

// plan 是校验与规整的结果。端点按逻辑名排序、集群按 brokers 排序：映射的迭代顺序不确定，
// 排序让日志、报错与收尾顺序可复现。
type plan struct {
	endpoints   []endpoint
	clusters    []*clusterPlan
	deadLetters map[string]string // 源端点的逻辑名 → 死信逻辑名
}

// planConfig 校验全部端点并规整成端点列表与集群列表。它不做任何 I/O：任何一个端点写错，
// 都在打开集群连接之前报错。
func planConfig(cfg Config) (*plan, error) {
	p := &plan{deadLetters: map[string]string{}}
	names := slices.Sorted(maps.Keys(cfg))
	byKey := map[string]*clusterPlan{}
	for _, name := range names {
		ep := cfg[name]
		e, err := planEndpoint(name, ep)
		if err != nil {
			return nil, err
		}
		key := clusterKey(ep.Brokers)
		c, shared := byKey[key]
		switch {
		case !shared:
			c = &clusterPlan{key: key, cfg: ep.Config, first: name}
			byKey[key] = c
		case !sameConnection(c.cfg, ep.Config):
			return nil, fmt.Errorf("kafkastarter: endpoint %q: connection config differs from the other endpoints on brokers %v"+
				": endpoints sharing a cluster must share client_id, sasl, tls and dial_timeout", name, ep.Brokers)
		}
		e.cluster = c
		e.mapping = messaging.NewTopicMapping(name, ep.Topic)
		p.endpoints = append(p.endpoints, e)
		if e.deadLetter != "" {
			p.deadLetters[name] = e.deadLetter
		}
	}
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		p.clusters = append(p.clusters, byKey[key])
	}

	// 死信目标要能收消息：它必须是配置里带 producer 的另一个端点。
	for _, name := range names {
		dest, ok := p.deadLetters[name]
		if !ok {
			continue
		}
		target, configured := cfg[dest]
		switch {
		case dest == name:
			return nil, fmt.Errorf("kafkastarter: endpoint %q: dead_letter %q must not point at the endpoint itself", name, dest)
		case !configured || target.Producer == nil:
			return nil, fmt.Errorf("kafkastarter: endpoint %q: dead_letter %q is not a producer endpoint: it must name an endpoint that has a producer section",
				name, dest)
		}
	}
	return p, nil
}

// planEndpoint 只管端点级规则；producer / consumer 块里驱动参数的其余校验留给驱动，
// 在 NewSender / NewReceiver 时报错（两件事都不建连接，晚一步校验没有代价）。
func planEndpoint(name string, ep Endpoint) (endpoint, error) {
	at := func(format string, args ...any) error {
		return fmt.Errorf("kafkastarter: endpoint %q: %s", name, fmt.Sprintf(format, args...))
	}
	if name == "" {
		return endpoint{}, errors.New("kafkastarter: endpoint name must not be empty")
	}
	switch {
	case len(ep.Brokers) == 0:
		return endpoint{}, at("brokers are required")
	case ep.Topic == "":
		return endpoint{}, at("topic is required: it is the physical topic that the logical name maps to")
	case ep.Producer == nil && ep.Consumer == nil:
		return endpoint{}, at("set producer or consumer, at least one")
	}
	// 物理 topic 名只写在端点上：块里是驱动自己的 topic 字段，写了就必须一致，免得两处各说各的。
	if p := ep.Producer; p != nil && p.Topic != "" && p.Topic != ep.Topic {
		return endpoint{}, at("producer.topic %q differs from the endpoint topic %q: set topic on the endpoint only", p.Topic, ep.Topic)
	}
	if c := ep.Consumer; c != nil && c.Topic != "" && c.Topic != ep.Topic {
		return endpoint{}, at("consumer.topic %q differs from the endpoint topic %q: set topic on the endpoint only", c.Topic, ep.Topic)
	}

	e := endpoint{producer: ep.Producer}
	if c := ep.Consumer; c != nil {
		if c.Group == "" {
			return endpoint{}, at("consumer.group is required")
		}
		opts, err := c.options()
		if err != nil {
			return endpoint{}, at("%s", err)
		}
		ccfg := c.ConsumerConfig
		ccfg.Topic = ep.Topic
		e.consumer = &ccfg
		e.options = opts
		e.inflightTimeout = messaging.DefaultInflightTimeout
		if c.InflightTimeout > 0 {
			e.inflightTimeout = c.InflightTimeout
		}
		e.deadLetter = c.DeadLetter
	}
	return e, nil
}

// options 把 consumer 块里的处理语义翻译成订阅选项。顺序无关紧要：这些选项各管一件事。
func (s *Subscription) options() ([]messaging.SubscribeOption, error) {
	var opts []messaging.SubscribeOption
	if s.Concurrency < 0 {
		return nil, fmt.Errorf("concurrency must not be negative, got %d", s.Concurrency)
	}
	if s.Concurrency > 0 {
		opts = append(opts, messaging.WithConcurrency(s.Concurrency))
	}
	if s.Buffer < 0 {
		return nil, fmt.Errorf("buffer must not be negative, got %d", s.Buffer)
	}
	if s.Buffer > 0 {
		opts = append(opts, messaging.WithBuffer(s.Buffer))
	}
	if s.InflightTimeout < 0 {
		return nil, fmt.Errorf("inflight_timeout must not be negative, got %s", s.InflightTimeout)
	}
	if s.InflightTimeout > 0 {
		opts = append(opts, messaging.WithInflightTimeout(s.InflightTimeout))
	}
	if s.Ordering != "" {
		mode, ok := orderingOf(s.Ordering)
		if !ok {
			return nil, fmt.Errorf("ordering %q is unknown (want auto, key or partition)", s.Ordering)
		}
		opts = append(opts, messaging.WithOrdering(mode))
	}
	if s.AckMode != "" {
		mode, ok := ackModeOf(s.AckMode)
		if !ok {
			return nil, fmt.Errorf("ack_mode %q is unknown (want auto or manual)", s.AckMode)
		}
		opts = append(opts, messaging.WithAckMode(mode))
	}
	if s.Retry != nil {
		opts = append(opts, messaging.WithMiddleware(messaging.Retry(s.Retry.Attempts, s.Retry.Delay)))
	}
	return opts, nil
}

// orderingOf 按名字取顺序模式：配置里写的字符串与 OrderingMode.String 返回的一致。
func orderingOf(name string) (messaging.OrderingMode, bool) {
	for _, mode := range []messaging.OrderingMode{messaging.OrderAuto, messaging.OrderByKey, messaging.OrderByPartition} {
		if mode.String() == name {
			return mode, true
		}
	}
	return 0, false
}

// ackModeOf 按名字取确认模式：配置里写的字符串与 AckMode.String 返回的一致。
func ackModeOf(name string) (messaging.AckMode, bool) {
	for _, mode := range []messaging.AckMode{messaging.AckAuto, messaging.AckManual} {
		if mode.String() == name {
			return mode, true
		}
	}
	return 0, false
}

// clusterKey 把 brokers 列表归一化（排序、去重后拼接）作为"同一个集群"的判定键：书写顺序不算差异。
func clusterKey(brokers []string) string {
	return strings.Join(slices.Compact(slices.Sorted(slices.Values(brokers))), ",")
}

// sameConnection 判断两个端点的连接与认证配置是否一致；brokers 本身不算，它们已经由 clusterKey 归一化。
func sameConnection(a, b kafka.Config) bool {
	a.Brokers, b.Brokers = nil, nil
	return reflect.DeepEqual(a, b)
}
