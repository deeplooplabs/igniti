// Package kafkastart 是 Kafka 的 start 模块：一个普通 provider，由装配层按 orbit.messaging.kafka
// 这一段配置建好集群连接、发布器与订阅器，启动期 Ping 一遍、登记健康检查，关闭挂进 Bootstrap 的收尾。
//
// 配置段是应用配置里类型为 Config 的那一个字段（装配层按类型找到它，应用不必指出它在哪），
// 习惯上放在 orbit.messaging.kafka。它是一个以逻辑 topic 名为键的映射，名字由应用自定，
// 发布与订阅都用它。每个端点写明它在哪个集群上（brokers）、对应哪个物理 topic（topic），
// 以及本进程往它发布（producer）还是订阅它（consumer）：
//
//	type Messaging struct {
//	    Kafka kafkastart.Config `yaml:"kafka"`
//	}
//
//	messaging:
//	  kafka:
//	    orders:
//	      brokers: [localhost:9092]
//	      topic: prod-orders
//	      producer: {}              # 本进程往它发布，生产参数取驱动的默认值
//	    order_events:
//	      brokers: [localhost:9092]  # 与 orders 同一个集群：共用一份连接
//	      topic: prod-order-events
//	      consumer:
//	        group: billing
//	        concurrency: 4
//	        dead_letter: order_events_dlt
//	    order_events_dlt:
//	      brokers: [localhost:9092]
//	      topic: prod-order-events-dlt
//	      producer: {}
//
// 用法三步：把 New 登记进 start.Provide（要选项就再登记一个 []Option 的 provider）；订阅 handler 挂在
// 依赖 *Kafka 的动作函数里——容器把它排在 New 之后执行，Run 之前挂齐；发布时按逻辑名取发布器。
//
//	boot, abort, err := start.New(ctx, cfg, start.Provide(
//	    kafkastart.New,
//	    start.Value([]kafkastart.Option{kafkastart.WithLogging()}),
//	    func(k *kafkastart.Kafka) error {
//	        return kafkastart.SubscribeTyped(k, "order_events", handleOrderEvent)
//	    },
//	))
//	if err != nil {
//	    return err // 配置写错、Kafka 连不上都在这里报，不会拖到第一次发布
//	}
//	defer abort()
//	publisher, err := start.Resolve[*kafkastart.Kafka](boot).Publisher("orders")
//	return boot.Run()
//
// 挂 handler 的窗口是 Build 之后、Run 之前：依赖 *Kafka 的动作函数，或 New 返回之后自己调 Subscribe。
// 配置成 consumer 的端点只要有一个没有 handler，消费 unit 启动即失败——配了订阅却没人处理，
// 多半是漏写了。
//
// 业务构造函数直接把 *Kafka 声明成参数：容器按依赖关系排在 New 之后调用它。
//
// Build 按逻辑名排序（映射的迭代顺序不确定，排序让日志与报错可复现）做五件事：先校验全部配置，
// 再按 brokers 归并出集群、逐个打开并登记关闭，然后 Ping 一遍，接着建发布器与订阅器，
// 最后登记名为 kafka 的消费 unit 与同名的健康检查（WithoutReadinessCheck 时不登记，Kafka
// 故障不再影响就绪探针）。端点级规则在这里校验（topic、consumer.group 必填，
// 处理语义的字段不许为负，dead_letter 必须指向另一个带 producer 的端点）；producer / consumer 块里
// 驱动参数的校验沿用 contrib/messaging/kafka，在建生产者、消费者时报错。消费 unit 在全部 unit
// 停止之前一直是运行的；发布器与集群连接在其后按建好的逆序关闭（发布器先把自己的生产者冲刷、关闭）。
//
// 机密不要写进文件：映射不参与环境变量覆盖（contrib/config 只按 env tag 覆盖 struct 字段，进不了 map，
// 端点名与每个端点的字段都一样），sasl.password 这类值在 YAML 里用 ${VAR} 占位符引用环境变量。
package kafkastart

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/deeplooplabs/orbit/contrib/messaging"
	"github.com/deeplooplabs/orbit/contrib/start"
)

// unitName 是登记的消费 unit 的名字；checkName 是健康检查项的名字，就绪探针的响应体里按它出现。
// 两者同名：检查的就是这个 unit 用的集群连接。没有消费端点时不登记 unit。
const (
	unitName  = "kafka"
	checkName = "kafka"
)

// pingTimeout 是启动期全部集群的 Ping 共用的一份预算：给"启动最多等多久"一个上界，
// 与 sqlstart 同一个直觉。ctx 先取消则以它为准。
const pingTimeout = 10 * time.Second

// defaultShutdownTimeout 与 orbit.WithShutdownTimeout 的默认值一致：shutdown_timeout 未设置时按它核对预算。
const defaultShutdownTimeout = 10 * time.Second

// New 是 Kafka starter 的 provider：配置段 + Bootstrap（+ 选项）→ 建好的 *Kafka。
// 登记进 start.Provide；选项经一个 []Option 的 provider 注入（见 start.Value 的文档）。
// 装配层按依赖关系排在依赖它的业务构造函数之前调用它。
func New(cfg Config, b *start.Bootstrap, opts ...Option) (*Kafka, error) {
	k := newKafka(cfg)
	for _, opt := range opts {
		if opt != nil {
			opt(k)
		}
	}
	if err := k.Build(b.Context(), b); err != nil {
		return nil, err
	}
	return k, nil
}

// Option 定制 starter 的产物，在 Build 之前作用在 *Kafka 上：
// 经一个 []Option 的 provider 注入（start.Value([]kafkastart.Option{...})）。
type Option func(*Kafka)

// WithoutPing 关闭启动期 Ping。Kafka 在启动时未必可达时用它；健康检查照样登记，
// 连通性交给就绪探针——代价是连不上的集群要到首次发布、订阅或探针时才暴露，而不是启用时就报错。
func WithoutPing() Option {
	return func(k *Kafka) {
		k.ping = false
	}
}

// WithoutReadinessCheck 不把 kafka 检查项登记进健康检查表。默认登记：就绪探针报告它，
// 集群连不上时探针 503，编排器把实例摘出流量。服务入口不走 Kafka 时用它——比如 HTTP 接单、
// 事件经 outbox 补发的服务，Kafka 故障不该摘流，要的是"Kafka 故障期间继续接单"的姿势；
// 代价是探针的响应体里不再出现 kafka 项，Kafka 连不上了探针看不出来，只能靠消费侧的报错日志。
// 启动期 Ping 不受影响（要一并关掉用 WithoutPing）；消费 unit、发布器与订阅器照常。
func WithoutReadinessCheck() Option {
	return func(k *Kafka) {
		k.readinessCheck = false
	}
}

// WithLogging 给每条订阅挂上 contrib/messaging 的日志中间件（messaging.Logging）：每条消息处理完
// 记一行 Debug，处理失败记一行 Error。它排在全部订阅中间件的最外面（WithSubscribeMiddleware 的在内层）。
//
// 日志器取装配层的（start.Config.Logging），所以它只能经 starter 开。成功的处理记在 Debug 级：
// logging.level 默认是 info，要看它们得把级别调到 debug。
func WithLogging() Option {
	return func(k *Kafka) {
		k.logging = true
	}
}

// WithPublisherMarshaler 换掉发布侧的默认编码器（JSON），供 Publisher.MarshalAndPublish 用。
func WithPublisherMarshaler(m messaging.Marshaler) Option {
	return func(k *Kafka) {
		k.publisherMarshaler = m
	}
}

// WithSubscriberMarshaler 换掉消费侧的默认解码器（JSON），供 SubscribeTyped 用。
func WithSubscriberMarshaler(m messaging.Marshaler) Option {
	return func(k *Kafka) {
		k.subscriberMarshaler = m
	}
}

// WithPublishMiddleware 给全部发布器接上中间件：按传入顺序嵌套，先传入者最外层。
func WithPublishMiddleware(mws ...messaging.PublishMiddleware) Option {
	return func(k *Kafka) {
		k.publishMws = append(k.publishMws, mws...)
	}
}

// WithSubscribeMiddleware 给全部订阅接上中间件：按传入顺序嵌套，先传入者最外层；
// WithLogging 的日志中间件排在更外面，consumer 块里的 retry 排在更里面。
func WithSubscribeMiddleware(mws ...messaging.SubscribeMiddleware) Option {
	return func(k *Kafka) {
		k.subscribeMws = append(k.subscribeMws, mws...)
	}
}

// WithErrorHandler 换掉处理失败时的默认动作（不确认、订阅以失败退出）。fn 在 Build 时拿到发布器，
// 返回的错误处理器作用于全部订阅。它不能与任何端点的 consumer.dead_letter 并用：两者都在定义
// "处理失败怎么办"，留着哪一个由你显式选。
func WithErrorHandler(fn func(pubs *messaging.Publishers) messaging.ErrorHandler) Option {
	return func(k *Kafka) {
		k.errorHandler = fn
	}
}

// WithErrorIsolation 打开错误隔离：一条订阅失败只停它自己（调 handler 报告），其余订阅继续。
// 默认是 fail-fast，一条订阅失败全部停止。handler 不能为 nil。
func WithErrorIsolation(handler messaging.SubscriptionErrorHandler) Option {
	return func(k *Kafka) {
		k.isolation, k.isolationSet = handler, true
	}
}

// WithReceiverCloseTimeout 设置每条订阅在排空结束后关闭 Receiver 的预算（默认 10s）：
// 停消费会话、最后一次提交位点都算在里面。0 表示不等待，负数在 Build 时报错。
func WithReceiverCloseTimeout(d time.Duration) Option {
	return func(k *Kafka) {
		k.closeTimeout = d
	}
}

// Kafka 是 Kafka start 模块的产物：Build 之后用 Publisher 按逻辑名取发布器、用 Subscribe 给订阅
// 端点挂 handler。它是 kafkastart.New 的产物，经 start.Resolve 取，不要自己构造。
type Kafka struct {
	cfg Config

	publisherMarshaler  messaging.Marshaler                                // WithPublisherMarshaler
	subscriberMarshaler messaging.Marshaler                                // WithSubscriberMarshaler
	publishMws          []messaging.PublishMiddleware                      // WithPublishMiddleware
	subscribeMws        []messaging.SubscribeMiddleware                    // WithSubscribeMiddleware
	logging             bool                                               // WithLogging
	errorHandler        func(*messaging.Publishers) messaging.ErrorHandler // WithErrorHandler
	isolation           messaging.SubscriptionErrorHandler                 // WithErrorIsolation
	isolationSet        bool                                               // WithErrorIsolation 是否调用过（nil 是合法入参）
	closeTimeout        time.Duration                                      // WithReceiverCloseTimeout
	ping                bool
	readinessCheck      bool

	mu         sync.Mutex
	built      bool
	byName     map[string]endpoint      // 逻辑名 → 规整后的端点
	consumers  []string                 // 配置了 consumer 的逻辑名，按字典序
	pubs       *messaging.Publishers    // 没有生产端点时为 nil
	subs       *messaging.Subscriptions // 没有消费端点时为 nil；不对外暴露
	marshaler  messaging.Marshaler      // 消费侧实际生效的解码器，SubscribeTyped 用
	subscribed map[string]struct{}      // 挂过 handler 的逻辑名
}

// newKafka 是构造函数：只存配置，不连接、不校验（两件事都在 Build 里）。
func newKafka(cfg Config) *Kafka {
	return &Kafka{
		cfg:            maps.Clone(cfg),
		ping:           true,
		readinessCheck: true,
		closeTimeout:   messaging.DefaultReceiverCloseTimeout,
		byName:         make(map[string]endpoint, len(cfg)),
		subscribed:     make(map[string]struct{}),
	}
}

// Build 是装配步骤：校验全部配置 → 打开集群并登记关闭 → Ping → 建发布器与订阅器
// → 登记消费 unit 与健康检查。配置非法、Kafka 连不上都在这里同步报错，由装配层原样归到 provider 名下。
func (k *Kafka) Build(ctx context.Context, b start.Builder) error {
	// 先校验全部配置：任何一个端点写错都不打开连接，不留半开的资源。
	p, err := planConfig(k.cfg)
	if err != nil {
		return err
	}
	if k.closeTimeout < 0 {
		return fmt.Errorf("kafkastart: receiver close timeout must not be negative, got %s", k.closeTimeout)
	}
	if k.errorHandler != nil && len(p.deadLetters) > 0 {
		return fmt.Errorf("kafkastart: WithErrorHandler cannot be combined with dead_letter (set for %s):"+
			" keep one way to handle failures", quoted(slices.Sorted(maps.Keys(p.deadLetters))))
	}
	logger := b.Logger()
	if len(p.endpoints) == 0 {
		k.mu.Lock()
		k.built = true
		k.mu.Unlock()
		logger.Debug("kafkastart: no endpoints configured")
		return nil
	}

	// 集群：建好一个就登记关闭。后面的步骤再失败，由 Abort 逆序关掉已经打开的。
	// 集群先于发布器登记，收尾时才排在发布器之后关：生产者先冲刷、关闭，轮到集群时只剩空闲连接。
	clusters := make([]clusterRef, 0, len(p.clusters))
	for _, c := range p.clusters {
		cl, err := openCluster(c.cfg, logger)
		// 连接配置的错归到集群上第一个端点的名下：错误里带得上逻辑名，找得到是哪一段配置。
		if err != nil {
			return fmt.Errorf("kafkastart: endpoint %q: %w", c.first, err)
		}
		if err := b.Closer(&brokerCloser{key: c.key, c: cl}); err != nil {
			_ = cl.Close(ctx)
			return err
		}
		c.handle = cl
		clusters = append(clusters, clusterRef{key: c.key, c: cl})
	}

	// 启动期连通性检查：打开集群只校验配置、不建连接，不 Ping 的话连不上要等到第一次收发才发现。
	if k.ping {
		pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
		defer cancel()
		if err := pingAll(pingCtx, clusters); err != nil {
			return err
		}
	}

	// 发布器：每个带 producer 的端点一个生产者，物理 topic 由端点的 topic 决定。
	senders := make(map[messaging.TopicMapping]messaging.Sender)
	var producers []string
	for _, e := range p.endpoints {
		if e.producer == nil {
			continue
		}
		cfg := *e.producer
		cfg.Topic = e.mapping.Physical()
		s, err := e.cluster.handle.NewSender(cfg)
		if err != nil {
			return fmt.Errorf("kafkastart: endpoint %q: %w", e.mapping.Logical(), err)
		}
		senders[e.mapping] = s
		producers = append(producers, e.mapping.Logical())
	}
	if len(senders) > 0 {
		publishersOpts := []messaging.PublishersOption{messaging.WithPublisherLogger(logger)}
		if k.publisherMarshaler != nil {
			publishersOpts = append(publishersOpts, messaging.WithPublisherMarshaler(k.publisherMarshaler))
		}
		if len(k.publishMws) > 0 {
			publishersOpts = append(publishersOpts, messaging.WithPublishMiddleware(k.publishMws...))
		}
		// NewPublishers 校验失败时会自己关掉全部生产者，之后不要再关它们。
		pubs, err := messaging.NewPublishers(senders, publishersOpts...)
		if err != nil {
			return fmt.Errorf("kafkastart: %w", err)
		}
		if err := b.Closer(&publishersCloser{p: pubs}); err != nil {
			_ = pubs.Close(ctx)
			return err
		}
		k.pubs = pubs
	}

	// 订阅器：每个带 consumer 的端点一个消费者。它们不是 closer—— Receiver 由订阅器在排空之后关闭，
	// 早于全部 closer；Run 之前就回滚（Abort）的话，由集群连接连带关掉它派生的句柄。
	receivers := make(map[messaging.TopicMapping]messaging.Receiver)
	var consumers []string
	var maxInflight time.Duration
	for _, e := range p.endpoints {
		if e.consumer == nil {
			continue
		}
		r, err := e.cluster.handle.NewReceiver(*e.consumer)
		if err != nil {
			return fmt.Errorf("kafkastart: endpoint %q: %w", e.mapping.Logical(), err)
		}
		receivers[e.mapping] = r
		consumers = append(consumers, e.mapping.Logical())
		maxInflight = max(maxInflight, e.inflightTimeout)
	}
	if len(receivers) > 0 {
		mws := slices.Clone(k.subscribeMws)
		if k.logging {
			mws = append([]messaging.SubscribeMiddleware{messaging.Logging(logger)}, mws...)
		}
		k.marshaler = messaging.JSONMarshaler{}
		if k.subscriberMarshaler != nil {
			k.marshaler = k.subscriberMarshaler
		}
		subsOpts := []messaging.SubscriptionsOption{
			messaging.WithSubscriberLogger(logger),
			messaging.WithSubscriberMarshaler(k.marshaler),
			messaging.WithReceiverCloseTimeout(k.closeTimeout),
			messaging.WithSubscribeMiddleware(mws...),
		}
		if eh := k.errorHandlerFor(p); eh != nil {
			subsOpts = append(subsOpts, messaging.WithErrorHandler(eh))
		}
		if k.isolationSet {
			subsOpts = append(subsOpts, messaging.WithErrorIsolation(k.isolation))
		}
		// NewSubscriptions 校验失败时会自己关掉全部消费者，之后不要再关它们。
		subs, err := messaging.NewSubscriptions(receivers, subsOpts...)
		if err != nil {
			return fmt.Errorf("kafkastart: %w", err)
		}
		if err := b.Unit(unitName, &consumerUnit{k: k}); err != nil {
			// unit 没登记上就不会被 Run 启动：订阅器还停在装配态，Down 会关掉全部消费者。
			_ = subs.Down(ctx)
			return err
		}
		k.subs = subs
		warnShutdownBudget(logger, b.Config().ShutdownTimeout, maxInflight, k.closeTimeout)
	}

	// 一个检查项盖住全部集群：就绪探针按它报告，连不上的集群在报错里按 brokers 认出来。
	// WithoutReadinessCheck 时不登记：Kafka 故障不再影响就绪探针，响应体里也不再出现 kafka 项。
	if k.readinessCheck {
		if err := b.Check(checkName, func(ctx context.Context) error { return pingAll(ctx, clusters) }); err != nil {
			return err
		}
	}

	k.mu.Lock()
	for _, e := range p.endpoints {
		k.byName[e.mapping.Logical()] = e
	}
	k.consumers = consumers
	k.built = true
	k.mu.Unlock()
	logger.Debug("kafkastart: ready",
		"clusters", clusterKeys(clusters), "producers", producers, "consumers", consumers,
		"ping", k.ping, "check", k.readinessCheck)
	return nil
}

// errorHandlerFor 拼出交给订阅器的错误处理器：WithErrorHandler 的优先；否则有端点配了 dead_letter
// 就按逻辑名路由——配了的转投死信，没配的沿用核心的默认行为（不确认，订阅以失败退出）。
func (k *Kafka) errorHandlerFor(p *plan) messaging.ErrorHandler {
	if k.errorHandler != nil {
		return k.errorHandler(k.pubs)
	}
	if len(p.deadLetters) == 0 {
		return nil
	}
	routes := make(map[string]messaging.ErrorHandler, len(p.deadLetters))
	for src, dest := range p.deadLetters {
		routes[src] = messaging.DLQErrorHandler(k.pubs, dest)
	}
	return func(ctx context.Context, msg *messaging.Message, err error) error {
		if dlq, ok := routes[msg.Destination]; ok {
			return dlq(ctx, msg, err)
		}
		return err
	}
}

// Publisher 按逻辑名取发布器。名字没有配置、那个端点没有 producer、或还没经过 New 时返回错误。
func (k *Kafka) Publisher(logical string) (*messaging.Publisher, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.built {
		return nil, errNotBuilt
	}
	if _, ok := k.byName[logical]; !ok {
		return nil, fmt.Errorf("kafkastart: topic %q is not configured (configured: %s)", logical, list(k.Names()))
	}
	p, ok := k.pubs.Get(logical)
	if !ok {
		return nil, fmt.Errorf("kafkastart: topic %q has no producer section", logical)
	}
	return p, nil
}

// Publishers 返回全部发布器的集合，业务代码可以直接用它做跨 topic 的批量发布。
// 没有任何端点配 producer、或还没经过 New 时返回 nil。
func (k *Kafka) Publishers() *messaging.Publishers {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.built {
		return nil
	}
	return k.pubs
}

// Names 返回全部逻辑 topic 名，按字典序。
func (k *Kafka) Names() []string {
	return slices.Sorted(maps.Keys(k.cfg))
}

// Subscribe 给一个配置了 consumer 的逻辑 topic 挂上 handler，只能在 Build 之后、Run 之前调用：
// 依赖 *Kafka 的动作函数里，或 New 返回之后。
//
// consumer 块推出的选项（concurrency、ordering、ack_mode、inflight_timeout、buffer、retry）先作用，
// opts 排在它们之后，可以覆盖。每个逻辑 topic 只能挂一次（contrib/messaging 的规定）。
func (k *Kafka) Subscribe(logical string, handler messaging.HandlerFunc, opts ...messaging.SubscribeOption) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.subscribe(logical, handler, opts)
}

// SubscribeTyped 是 Subscribe 的类型化版本：按消费侧的解码器（JSON，或 WithSubscriberMarshaler 换的）
// 把消息体解成 T 再交给 handler，解码失败算一次处理失败。
func SubscribeTyped[T any](k *Kafka, logical string, handler messaging.TypedHandler[T], opts ...messaging.SubscribeOption) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.subscribe(logical, messaging.HandleTyped(k.marshaler, handler), opts)
}

// subscribe 是 Subscribe 与 SubscribeTyped 的共同实现，调用方持有 k.mu：挂 handler 的登记与
// "哪些端点挂过了"的记账在同一把锁下做，消费 unit 启动时的完整性核对才拿得到一致的视图。
func (k *Kafka) subscribe(logical string, handler messaging.HandlerFunc, opts []messaging.SubscribeOption) error {
	if !k.built {
		return errNotBuilt
	}
	e, ok := k.byName[logical]
	if !ok {
		return fmt.Errorf("kafkastart: topic %q is not configured (configured: %s)", logical, list(k.Names()))
	}
	if e.consumer == nil {
		return fmt.Errorf("kafkastart: topic %q has no consumer section", logical)
	}
	if err := k.subs.Subscribe(logical, handler, append(slices.Clone(e.options), opts...)...); err != nil {
		return fmt.Errorf("kafkastart: topic %q: %w", logical, err)
	}
	k.subscribed[logical] = struct{}{}
	return nil
}

// missingHandlers 返回配置了 consumer、却还没挂 handler 的逻辑名，按字典序。
func (k *Kafka) missingHandlers() []string {
	var missing []string
	for _, name := range k.consumers {
		if _, ok := k.subscribed[name]; !ok {
			missing = append(missing, name)
		}
	}
	return missing
}

// errNotBuilt 是产物还没经过 Build 时每个取用方法返回的错误。
var errNotBuilt = errors.New("kafkastart: kafka is not built: take *Kafka from the container (kafkastart.New)")

// consumerUnit 把订阅器交给 Run 并发启动。
type consumerUnit struct{ k *Kafka }

// Up 先核对完整性再启动：配置成 consumer 的端点只要有一个没挂 handler 就报错。
// 订阅器自己允许"一条订阅都没有"报错退出，但那样进程会一起停掉，报错还不如在启动时说清楚缺了谁。
func (u *consumerUnit) Up(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	u.k.mu.Lock()
	subs, missing := u.k.subs, u.k.missingHandlers()
	u.k.mu.Unlock()
	if len(missing) > 0 {
		return fmt.Errorf("kafkastart: %d topic(s) are configured as consumers but have no handler: %s;"+
			" call Kafka.Subscribe before Run", len(missing), strings.Join(missing, ", "))
	}
	return subs.Up(ctx)
}

// Down 请求全部订阅停止：丢弃还没开始处理的消息，等在途 handler 排空，最后关闭 Receiver 并提交位点。
func (u *consumerUnit) Down(ctx context.Context) error {
	u.k.mu.Lock()
	subs := u.k.subs
	u.k.mu.Unlock()
	return subs.Down(ctx)
}

// clusterRef 是 Build 期间打开的一个集群连接，健康检查按它逐个 Ping。
type clusterRef struct {
	key string
	c   cluster
}

// pingAll 逐个 Ping 集群，把失败按集群归并成一条错误：同时列出全部连不上的集群，而不是只报第一个。
func pingAll(ctx context.Context, clusters []clusterRef) error {
	var errs []error
	for _, c := range clusters {
		if err := c.c.Ping(ctx); err != nil {
			errs = append(errs, fmt.Errorf("kafkastart: ping %s: %w", c.key, err))
		}
	}
	return errors.Join(errs...)
}

// warnShutdownBudget 在关停预算盖不住消费端的排空预算时告警。排空要等在途 handler（至多 inflight_timeout），
// 再关 Receiver（至多 receiver close timeout）；orbit.shutdown_timeout 比它们的和小，关停就会被外层预算
// 先一步掐断：在途的消息没确认就断开，下次启动重新投递。只告警不改配置——要不要调由应用决定。
func warnShutdownBudget(logger *slog.Logger, shutdownTimeout, inflight, closeTimeout time.Duration) {
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownTimeout
	}
	if need := inflight + closeTimeout; shutdownTimeout < need {
		logger.Warn("kafkastart: shutdown budget is smaller than the consumer drain budget",
			"shutdown_timeout", shutdownTimeout,
			"inflight_timeout", inflight,
			"receiver_close_timeout", closeTimeout,
			"need", need,
			"hint", "raise orbit.shutdown_timeout or lower consumer.inflight_timeout")
	}
}

// brokerCloser 关掉集群连接，连同它派生的、还活着的句柄。它跑在全部 unit 停止之后，
// 并受 Bootstrap 的 close_timeout 预算约束。
type brokerCloser struct {
	key string
	c   cluster
}

func (c *brokerCloser) String() string { return "kafka broker " + c.key }

func (c *brokerCloser) Close(ctx context.Context) error { return c.c.Close(ctx) }

// publishersCloser 关掉全部发布器（各生产者先冲刷再关闭）。它登记在集群之后，所以先于集群关闭：
// 轮到集群时生产者已经关好，集群那边只剩空闲连接。
type publishersCloser struct{ p *messaging.Publishers }

func (c *publishersCloser) String() string { return "kafka publishers" }

func (c *publishersCloser) Close(ctx context.Context) error { return c.p.Close(ctx) }

// clusterKeys 取集群的 brokers 列表（日志用）。
func clusterKeys(clusters []clusterRef) []string {
	out := make([]string, len(clusters))
	for i, c := range clusters {
		out[i] = c.key
	}
	return out
}

// list 把名字排成一行（错误信息用）；一个都没有时说 none。
func list(names []string) string {
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ", ")
}

// quoted 把名字逐个加引号后排成一行（错误信息用）。
func quoted(names []string) string {
	out := make([]string, len(names))
	for i, name := range names {
		out[i] = strconv.Quote(name)
	}
	return strings.Join(out, ", ")
}
