package kafkastarter

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit/contrib/config"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	"github.com/deeplooplabs/orbit/contrib/messaging/kafka"
)

// endpointAt 建一个落在 brokers 上、指向物理 topic 的端点，既不生产也不订阅。
func endpointAt(brokers []string, topic string) Endpoint {
	return Endpoint{Config: kafka.Config{Brokers: brokers}, Topic: topic}
}

// produce 让端点带上生产配置（nil 取全部默认值）。
func produce(ep Endpoint, p *kafka.ProducerConfig) Endpoint {
	ep.Producer = p
	if ep.Producer == nil {
		ep.Producer = &kafka.ProducerConfig{}
	}
	return ep
}

// consume 让端点带上订阅配置。
func consume(ep Endpoint, sub *Subscription) Endpoint {
	ep.Consumer = sub
	return ep
}

var (
	one   = []string{"b1:9092"}
	other = []string{"other:9092"}
)

// planConfig 把一段配置规整成排好序的端点与集群：同集群的端点共用一份集群计划，
// 物理 topic 只由端点的 topic 决定，消费块翻译成订阅选项。
func TestPlanConfig(t *testing.T) {
	// 同一组 brokers 的两种书写顺序：归一化之后是同一个集群。
	forward := kafka.Config{Brokers: []string{"b1:9092", "b2:9092"}, ClientID: "billing"}
	shuffled := kafka.Config{Brokers: []string{"b2:9092", "b1:9092"}, ClientID: "billing"}
	cfg := Config{
		"events": {
			Config: shuffled,
			Topic:  "prod-events",
			Consumer: &Subscription{
				ConsumerConfig:  kafka.ConsumerConfig{Group: "billing", StartOffset: "latest"},
				Concurrency:     3,
				Ordering:        "key",
				AckMode:         "manual",
				InflightTimeout: 5 * time.Second,
				Buffer:          2,
				Retry:           &RetryConfig{Attempts: 3, Delay: time.Second},
				DeadLetter:      "events_dlt",
			},
		},
		"orders":     Endpoint{Config: forward, Topic: "prod-orders", Producer: &kafka.ProducerConfig{BatchSize: 7}},
		"events_dlt": produce(Endpoint{Config: forward, Topic: "prod-dlt"}, nil),
		// 块里的 topic 与端点的一致：允许。
		"audit": produce(endpointAt(other, "prod-audit"), &kafka.ProducerConfig{Topic: "prod-audit"}),
	}

	p, err := planConfig(cfg)
	if err != nil {
		t.Fatalf("planConfig() = %v", err)
	}

	var names []string
	byName := map[string]endpoint{}
	for _, e := range p.endpoints {
		names = append(names, e.mapping.Logical())
		byName[e.mapping.Logical()] = e
	}
	if want := []string{"audit", "events", "events_dlt", "orders"}; !slices.Equal(names, want) {
		t.Errorf("端点顺序 = %v, want 按逻辑名排序 %v", names, want)
	}
	var keys []string
	for _, c := range p.clusters {
		keys = append(keys, c.key)
	}
	if want := []string{"b1:9092,b2:9092", "other:9092"}; !slices.Equal(keys, want) {
		t.Errorf("集群 = %v, want %v", keys, want)
	}

	events, orders, dlt, audit := byName["events"], byName["orders"], byName["events_dlt"], byName["audit"]
	// orders 的 brokers 与 events 顺序不同，仍然归到同一个集群；audit 在另一个集群上。
	if events.cluster != orders.cluster || events.cluster != dlt.cluster {
		t.Errorf("events / orders / events_dlt 没有共用一份集群计划")
	}
	if audit.cluster == events.cluster {
		t.Errorf("audit 与其余端点 brokers 不同，却在同一个集群计划里")
	}
	if got := events.cluster.cfg.ClientID; got != "billing" {
		t.Errorf("集群的 client_id = %q, want billing", got)
	}

	if got, want := events.mapping.Logical(), "events"; got != want {
		t.Errorf("events 的逻辑名 = %q, want %q", got, want)
	}
	if got, want := events.mapping.Physical(), "prod-events"; got != want {
		t.Errorf("events 的物理名 = %q, want %q", got, want)
	}
	if events.producer != nil {
		t.Errorf("events 没有 producer 块，却被当成生产端点")
	}
	if events.consumer == nil || events.consumer.Topic != "prod-events" || events.consumer.Group != "billing" || events.consumer.StartOffset != "latest" {
		t.Errorf("events 的消费配置 = %+v, want 驱动参数原样保留、Topic 取端点的 topic", events.consumer)
	}
	if got := len(events.options); got != 6 {
		t.Errorf("events 的订阅选项 = %d 个, want 6（concurrency / buffer / inflight_timeout / ordering / ack_mode / retry）", got)
	}
	if events.inflightTimeout != 5*time.Second {
		t.Errorf("events 的排空窗口 = %s, want 5s", events.inflightTimeout)
	}
	if events.deadLetter != "events_dlt" {
		t.Errorf("events 的死信 = %q, want events_dlt", events.deadLetter)
	}

	if orders.producer == nil || orders.producer.BatchSize != 7 {
		t.Errorf("orders 的生产配置 = %+v, want 原样保留（BatchSize 7）", orders.producer)
	}
	if orders.consumer != nil {
		t.Errorf("orders 没有 consumer 块，却被当成订阅端点")
	}
	if orders.inflightTimeout != 0 {
		t.Errorf("orders 不订阅，排空窗口 = %s, want 0", orders.inflightTimeout)
	}
	if got, want := p.deadLetters, map[string]string{"events": "events_dlt"}; len(got) != 1 || got["events"] != want["events"] {
		t.Errorf("死信路由 = %v, want %v", got, want)
	}

	// 规整不改写应用的配置：块里的 topic 本来是空的，现在还得是空的。
	if got := cfg["orders"].Producer.Topic; got != "" {
		t.Errorf("planConfig 改写了应用配置：orders.Producer.Topic = %q", got)
	}
	if got := cfg["events"].Consumer.Topic; got != "" {
		t.Errorf("planConfig 改写了应用配置：events.Consumer.Topic = %q", got)
	}
}

// 订阅块只写 group 时，处理语义全部取 contrib/messaging 的默认值：不产生任何订阅选项。
func TestPlanConfig_ConsumerDefaults(t *testing.T) {
	ep := consume(endpointAt(one, "prod-events"), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "billing"}})
	p, err := planConfig(Config{"events": ep})
	if err != nil {
		t.Fatalf("planConfig() = %v", err)
	}
	e := p.endpoints[0]
	if len(e.options) != 0 {
		t.Errorf("订阅选项 = %d 个, want 0", len(e.options))
	}
	if e.inflightTimeout != messaging.DefaultInflightTimeout {
		t.Errorf("排空窗口 = %s, want 核心默认值 %s", e.inflightTimeout, messaging.DefaultInflightTimeout)
	}
	if e.deadLetter != "" {
		t.Errorf("死信 = %q, want 空", e.deadLetter)
	}
	if len(p.clusters) != 1 || len(p.deadLetters) != 0 {
		t.Errorf("集群 %d 个、死信路由 %d 条, want 1 个、0 条", len(p.clusters), len(p.deadLetters))
	}
}

// 一段都不写也是合法配置：没有端点，也没有集群。
func TestPlanConfig_Empty(t *testing.T) {
	for _, cfg := range []Config{nil, {}} {
		p, err := planConfig(cfg)
		if err != nil {
			t.Fatalf("planConfig(%v) = %v", cfg, err)
		}
		if len(p.endpoints) != 0 || len(p.clusters) != 0 {
			t.Errorf("planConfig(%v) 留下了端点或集群：%+v", cfg, p)
		}
	}
}

// 端点级规则在这里一次报完，错误里带得上端点名；任何一个出错都不该留下部分结果。
func TestPlanConfig_Errors(t *testing.T) {
	two := []string{"b1:9092", "b2:9092"}
	cases := []struct {
		name string
		cfg  Config
		want string
	}{
		{"端点名为空", Config{"": endpointAt(one, "t")},
			"kafkastarter: endpoint name must not be empty"},
		{"没有 brokers", Config{"x": {Topic: "t", Producer: &kafka.ProducerConfig{}}},
			`kafkastarter: endpoint "x": brokers are required`},
		{"没有 topic", Config{"x": produce(endpointAt(one, ""), nil)},
			`kafkastarter: endpoint "x": topic is required: it is the physical topic that the logical name maps to`},
		{"既不生产也不订阅", Config{"x": endpointAt(one, "t")},
			`kafkastarter: endpoint "x": set producer or consumer, at least one`},
		{"producer.topic 与端点不一致", Config{"x": produce(endpointAt(one, "t"), &kafka.ProducerConfig{Topic: "other"})},
			`kafkastarter: endpoint "x": producer.topic "other" differs from the endpoint topic "t": set topic on the endpoint only`},
		{"consumer.topic 与端点不一致", Config{"x": consume(endpointAt(one, "t"), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Topic: "other", Group: "g"}})},
			`kafkastarter: endpoint "x": consumer.topic "other" differs from the endpoint topic "t": set topic on the endpoint only`},
		{"consumer 没有 group", Config{"x": consume(endpointAt(one, "t"), &Subscription{})},
			`kafkastarter: endpoint "x": consumer.group is required`},
		{"concurrency 为负", Config{"x": consume(endpointAt(one, "t"), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g"}, Concurrency: -1})},
			`kafkastarter: endpoint "x": concurrency must not be negative, got -1`},
		{"buffer 为负", Config{"x": consume(endpointAt(one, "t"), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g"}, Buffer: -2})},
			`kafkastarter: endpoint "x": buffer must not be negative, got -2`},
		{"inflight_timeout 为负", Config{"x": consume(endpointAt(one, "t"), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g"}, InflightTimeout: -time.Second})},
			`kafkastarter: endpoint "x": inflight_timeout must not be negative, got -1s`},
		{"ordering 写错", Config{"x": consume(endpointAt(one, "t"), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g"}, Ordering: "random"})},
			`kafkastarter: endpoint "x": ordering "random" is unknown (want auto, key or partition)`},
		{"ack_mode 写错", Config{"x": consume(endpointAt(one, "t"), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g"}, AckMode: "later"})},
			`kafkastarter: endpoint "x": ack_mode "later" is unknown (want auto or manual)`},
		{"dead_letter 指向没配置的端点", Config{"x": consume(produce(endpointAt(one, "t"), nil), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g"}, DeadLetter: "nope"})},
			`kafkastarter: endpoint "x": dead_letter "nope" is not a producer endpoint: it must name an endpoint that has a producer section`},
		{"dead_letter 指向只订阅的端点", Config{
			"x":    consume(produce(endpointAt(one, "t"), nil), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g"}, DeadLetter: "nope"}),
			"nope": consume(endpointAt(one, "t2"), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g2"}}),
		}, `kafkastarter: endpoint "x": dead_letter "nope" is not a producer endpoint: it must name an endpoint that has a producer section`},
		{"dead_letter 指向自己", Config{"x": consume(produce(endpointAt(one, "t"), nil), &Subscription{ConsumerConfig: kafka.ConsumerConfig{Group: "g"}, DeadLetter: "x"})},
			`kafkastarter: endpoint "x": dead_letter "x" must not point at the endpoint itself`},
		{"同集群的 client_id 不一致", Config{
			"a": produce(endpointAt(one, "ta"), nil),
			"b": produce(Endpoint{Config: kafka.Config{Brokers: one, ClientID: "other"}, Topic: "tb"}, nil),
		}, `kafkastarter: endpoint "b": connection config differs from the other endpoints on brokers [b1:9092]:` +
			" endpoints sharing a cluster must share client_id, sasl, tls and dial_timeout"},
		{"同集群的 sasl 不一致", Config{
			"a": produce(endpointAt(one, "ta"), nil),
			"b": produce(Endpoint{Config: kafka.Config{Brokers: one, SASL: &kafka.SASLConfig{Username: "u", Password: "p"}}, Topic: "tb"}, nil),
		}, `kafkastarter: endpoint "b": connection config differs from the other endpoints on brokers [b1:9092]:` +
			" endpoints sharing a cluster must share client_id, sasl, tls and dial_timeout"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := planConfig(tc.cfg)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("planConfig() = %v\nwant %s", err, tc.want)
			}
			if p != nil {
				t.Errorf("planConfig 出错时留下了部分结果：%+v", p)
			}
		})
	}

	// brokers 不同就不算同一个集群，连接配置各写各的。
	epA := produce(Endpoint{Config: kafka.Config{Brokers: one, ClientID: "a"}, Topic: "ta"}, nil)
	epB := produce(Endpoint{Config: kafka.Config{Brokers: two, ClientID: "b"}, Topic: "tb"}, nil)
	if _, err := planConfig(Config{"a": epA, "b": epB}); err != nil {
		t.Errorf("brokers 不同的端点各用各的连接配置，planConfig() = %v", err)
	}
	// 同集群的端点 sasl 配置一样（各自一份指针、内容相同）：算一致。
	epC := produce(Endpoint{Config: kafka.Config{Brokers: one, SASL: &kafka.SASLConfig{Username: "u", Password: "p"}}, Topic: "tc"}, nil)
	epD := produce(Endpoint{Config: kafka.Config{Brokers: one, SASL: &kafka.SASLConfig{Username: "u", Password: "p"}}, Topic: "td"}, nil)
	if _, err := planConfig(Config{"c": epC, "d": epD}); err != nil {
		t.Errorf("内容相同的 sasl 配置被判成不一致，planConfig() = %v", err)
	}
}

// 配置里写的名字与枚举的 String 一致：两边各改各的，这个测试提醒对齐。
func TestModeNames(t *testing.T) {
	for _, mode := range []messaging.OrderingMode{messaging.OrderAuto, messaging.OrderByKey, messaging.OrderByPartition} {
		got, ok := orderingOf(mode.String())
		if !ok || got != mode {
			t.Errorf("orderingOf(%q) = %v, %v; want %v, true", mode.String(), got, ok, mode)
		}
	}
	for _, mode := range []messaging.AckMode{messaging.AckAuto, messaging.AckManual} {
		got, ok := ackModeOf(mode.String())
		if !ok || got != mode {
			t.Errorf("ackModeOf(%q) = %v, %v; want %v, true", mode.String(), got, ok, mode)
		}
	}
	if _, ok := orderingOf("KEY"); ok {
		t.Errorf("orderingOf(%q) = true, want false（名字区分大小写）", "KEY")
	}
	if _, ok := ackModeOf("automatic"); ok {
		t.Errorf("ackModeOf(%q) = true, want false", "automatic")
	}
}

// ---- YAML ----

// yamlConfig 是应用里承载配置段的那一层：orbit.messaging.kafka。
type yamlConfig struct {
	Messaging struct {
		Kafka Config `yaml:"kafka"`
	} `yaml:"messaging"`
}

// loadYAML 走 contrib/config 把一段 YAML 解成 Config，与真实应用走同一条路。
func loadYAML(t *testing.T, body string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("写配置文件: %v", err)
	}
	got, err := config.Load(yamlConfig{}, config.WithFile(path), config.WithoutEnv())
	if err != nil {
		return nil, err
	}
	return got.Messaging.Kafka, nil
}

// 连接参数内联在端点下，驱动的生产 / 消费参数内联在各自的块里，处理语义与它们并排。
func TestConfig_DecodeYAML(t *testing.T) {
	got, err := loadYAML(t, `
messaging:
  kafka:
    orders:
      brokers: [b1:9092, b2:9092]
      client_id: billing
      dial_timeout: 5s
      topic: prod-orders
      producer: {}
    events:
      brokers: [b1:9092]
      topic: prod-events
      producer:
        required_acks: 1
        batch_size: 50
      consumer:
        group: billing
        start_offset: latest
        concurrency: 4
        ordering: key
        ack_mode: manual
        inflight_timeout: 20s
        buffer: 8
        retry:
          attempts: 3
          delay: 100ms
        dead_letter: orders
    archived:
      brokers: [b1:9092]
      topic: prod-archived
      producer:
`)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	orders := got["orders"]
	if !slices.Equal(orders.Brokers, []string{"b1:9092", "b2:9092"}) || orders.ClientID != "billing" || orders.DialTimeout != 5*time.Second {
		t.Errorf("orders 的连接配置 = %+v", orders.Config)
	}
	if orders.Topic != "prod-orders" {
		t.Errorf("orders.topic = %q, want prod-orders", orders.Topic)
	}
	// producer: {} 是"生产、参数取默认值"。
	if orders.Producer == nil || *orders.Producer != (kafka.ProducerConfig{}) {
		t.Errorf("orders.Producer = %+v, want 非-nil 的零值", orders.Producer)
	}

	events := got["events"]
	if events.Producer == nil || events.Producer.RequiredAcks != 1 || events.Producer.BatchSize != 50 {
		t.Errorf("events.Producer = %+v, want required_acks 1、batch_size 50", events.Producer)
	}
	want := &Subscription{
		ConsumerConfig:  kafka.ConsumerConfig{Group: "billing", StartOffset: "latest"},
		Concurrency:     4,
		Ordering:        "key",
		AckMode:         "manual",
		InflightTimeout: 20 * time.Second,
		Buffer:          8,
		Retry:           &RetryConfig{Attempts: 3, Delay: 100 * time.Millisecond},
		DeadLetter:      "orders",
	}
	if got, want := events.Consumer, want; got == nil || !reflect.DeepEqual(got, want) {
		t.Errorf("events.Consumer = %+v\nwant %+v", got, want)
	}

	// producer: 后面什么都没写是"没设"，不等于 producer: {}。这样的端点既不生产也不订阅，
	// 通不过校验——所以只生产 / 只订阅的进程要把不用的那头整块删掉。
	if archived := got["archived"]; archived.Producer != nil || archived.Consumer != nil {
		t.Errorf("archived 的 producer / consumer = %+v / %+v, want 都是 nil", archived.Producer, archived.Consumer)
	}
	delete(got, "archived")
	if _, err := planConfig(got); err != nil {
		t.Errorf("解出来的配置通不过校验: %v", err)
	}
}

// 拼错的键在加载时就是错误，不会静默不生效。
func TestConfig_DecodeYAMLRejectsUnknownKeys(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		want string
	}{
		{"连接参数拼错", "      brokrs: [b1:9092]\n", "brokrs"},
		{"处理语义拼错", "        concurency: 2\n", "concurency"},
		{"驱动参数拼错", "        start_offsett: latest\n", "start_offsett"},
		{"端点级拼错", "      topics: prod-orders\n", "topics"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := "messaging:\n  kafka:\n    x:\n      brokers: [b1:9092]\n      topic: t\n      consumer:\n        group: g\n" + tc.yaml
			_, err := loadYAML(t, body)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Load() = %v\nwant 报出未知键 %s", err, tc.want)
			}
		})
	}
}
