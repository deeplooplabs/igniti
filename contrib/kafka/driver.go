package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/deeplooplabs/ignite/contrib/messaging"
	segkafka "github.com/segmentio/kafka-go"
)

// 编译期断言：*Driver 实现 messaging.Driver 接口。
var _ messaging.Driver = (*Driver)(nil)

type readerAPI interface {
	FetchMessage(ctx context.Context) (segkafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...segkafka.Message) error
	Close() error
}

type writerAPI interface {
	WriteMessages(ctx context.Context, msgs ...segkafka.Message) error
	Close() error
}

// errNoPartitions 表示 topic 尚未在集群上可见（没有任何分区）。
var errNoPartitions = errors.New("kafka: topic has no partitions yet")

// Driver 是 Kafka 后端驱动（实现 messaging.Driver）。
//
// 设计要点：
//   - 每个消费成员 = 一个独立 *kafka.Reader（消费者组成员）+ 一个严格串行的消费循环。
//     同一时刻单成员只有 1 条在途消息，处理完并确认后才 CommitMessages 并拉取下一条。
//   - CommitInterval 固定为 0（kafka-go 语义：CommitMessages 同步提交到 broker 并等待结果），
//     绝不出现"handler 完成但位移异步未落盘就宕机"的模糊窗口。
//   - **未确认即停止推进**：deliver 返回 false 且 ctx 仍存活时，成员立刻停止拉取与提交并返回
//     ErrUnacknowledged —— 消费组每个分区只记录最高位移，若继续拉取并提交后续消息，
//     未确认的那条会被连带提交而静默丢失。
//   - 致命错误（认证/授权/协议/配置类）立刻返回，绝不变成无限重建循环；
//     可恢复错误优先在原 Reader 上退避重试（kafka-go Reader 自带重连与重平衡），
//     只有 Reader 已关闭（io.EOF）才重建，避免 leaveGroup/joinGroup 引发 rebalance 风暴。
//   - 重试/重投业务消息由 messaging 内核统一处理，本驱动从不重投业务消息。
type Driver struct {
	cfg       Config
	logger    *slog.Logger
	transport *segkafka.Transport
	dialer    *segkafka.Dialer

	writer    writerAPI
	newReader func(topic, group string) (readerAPI, error)
	waitTopic func(ctx context.Context, topic string) error

	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	closed    bool
	consumeWG sync.WaitGroup
	closeOnce sync.Once
	closeDone chan struct{}
}

// Option 配置 Kafka Driver。
type Option func(*Driver)

// WithLogger 设置日志（默认 slog.Default()，绝不修改全局默认 logger）。
func WithLogger(l *slog.Logger) Option {
	return func(d *Driver) {
		if l != nil {
			d.logger = l
		}
	}
}

// New 创建 Kafka Driver。参数做同步校验（Brokers 非空、认证算法合法、TLS CA 证书可读且有效、
// 消费者参数自洽），但不立即连接 broker（惰性连接；需要启动即确认连通性时可显式调用 Ping(ctx)）。
func New(cfg Config, opts ...Option) (*Driver, error) {
	nc, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	saslMech, err := buildSASLMechanism(nc.SASL)
	if err != nil {
		return nil, err
	}
	var tlsCfg *tls.Config
	if nc.TLS != nil && nc.TLS.Enabled {
		tlsCfg, err = buildTLSConfig(*nc.TLS)
		if err != nil {
			return nil, err
		}
	}
	transport := &segkafka.Transport{
		ClientID:    nc.ClientID,
		DialTimeout: 10 * time.Second,
		IdleTimeout: 60 * time.Second,
		MetadataTTL: 3 * time.Second, // 默认 6s 太长：topic 自动创建窗口内 negative metadata 不宜缓存过久
		TLS:         tlsCfg,
		SASL:        saslMech,
	}
	dialer := &segkafka.Dialer{
		Timeout:       10 * time.Second,
		ClientID:      nc.ClientID,
		TLS:           tlsCfg,
		SASLMechanism: saslMech,
	}

	ctx, cancel := context.WithCancel(context.Background())
	d := &Driver{
		cfg:       nc,
		logger:    slog.Default(),
		transport: transport,
		dialer:    dialer,
		ctx:       ctx,
		cancel:    cancel,
		closeDone: make(chan struct{}),
	}
	for _, fn := range opts {
		if fn != nil {
			fn(d)
		}
	}

	d.writer = &segkafka.Writer{
		Addr: segkafka.TCP(nc.Brokers...),
		// Topic 留空：按每条消息的 Topic 字段发送，跨 topic 共享同一 Writer（官方推荐用法）
		Topic: "",
		// Consistent 必须为 false：kafka-go 文档明确警告"空非 nil key 永远哈希到同一分区"，
		// 开启 Consistent 会让无 key 消息全部堆到一个分区（热分区 + 单成员串行 = 吞吐塌陷）。
		// 有 key 的消息仍按 murmur2 路由（同 key 同分区，保序）。
		Balancer:               &segkafka.Murmur2Balancer{},
		RequiredAcks:           segkafka.RequiredAcks(nc.Producer.RequiredAcks),
		BatchSize:              nc.Producer.BatchSize,
		BatchBytes:             nc.Producer.BatchBytes,
		BatchTimeout:           nc.Producer.BatchTimeout,
		MaxAttempts:            nc.Producer.MaxAttempts,
		WriteBackoffMin:        nc.Producer.WriteBackoffMin,
		WriteBackoffMax:        nc.Producer.WriteBackoffMax,
		WriteTimeout:           nc.Producer.WriteTimeout,
		Compression:            compressionOf(nc.Producer.Compression),
		AllowAutoTopicCreation: *nc.Producer.AllowAutoTopicCreation,
		Transport:              transport,
	}
	// kafka.Writer 本身实现了 WriteMessages/Close，满足 writerAPI

	d.newReader = func(topic, group string) (r readerAPI, err error) {
		// kafka-go 的 NewReader 对非法配置直接 panic；这里转成 error，绝不让进程崩掉
		defer func() {
			if p := recover(); p != nil {
				r, err = nil, fmt.Errorf("kafka: build reader for topic %q group %q: %v", topic, group, p)
			}
		}()
		rc := segkafka.ReaderConfig{
			Brokers:               nc.Brokers,
			GroupID:               group,
			Topic:                 topic,
			Dialer:                dialer,
			MinBytes:              nc.Consumer.MinBytes,
			MaxBytes:              nc.Consumer.MaxBytes,
			MaxWait:               nc.Consumer.MaxWait,
			HeartbeatInterval:     nc.Consumer.HeartbeatInterval,
			SessionTimeout:        nc.Consumer.SessionTimeout,
			RebalanceTimeout:      nc.Consumer.RebalanceTimeout,
			StartOffset:           startOffsetOf(nc.Consumer.StartOffset),
			CommitInterval:        0, // 0 = CommitMessages 同步提交位移并等待 broker 应答
			WatchPartitionChanges: true,
		}
		return segkafka.NewReader(rc), nil // *segkafka.Reader 满足 readerAPI
	}
	d.waitTopic = d.waitTopicReady
	return d, nil
}

// Publish 把事件批量写入对应物理 topic。events 为空直接返回 nil。
// 同步等待 broker 按 RequiredAcks 确认（受 ctx 超时/取消约束）。
func (d *Driver) Publish(ctx context.Context, topic string, events ...messaging.RawEvent) error {
	if topic == "" {
		return messaging.ErrInvalidTopic
	}
	if len(events) == 0 {
		return nil
	}
	if d.isClosed() {
		return messaging.ErrClosed
	}
	msgs := make([]segkafka.Message, 0, len(events))
	for _, ev := range events {
		headers := make([]segkafka.Header, 0, len(ev.Headers)+1)
		hasIDHeader := false
		for k, v := range ev.Headers {
			headers = append(headers, segkafka.Header{Key: k, Value: []byte(v)})
			if k == messaging.HeaderID {
				hasIDHeader = true
			}
		}
		if !hasIDHeader && ev.ID != "" {
			headers = append(headers, segkafka.Header{Key: messaging.HeaderID, Value: []byte(ev.ID)})
		}
		ts := ev.Timestamp
		if ts.IsZero() {
			ts = time.Now()
		}
		// 空 Key 必须传 nil（而不是空切片）：nil 表示"无 key"，由 balancer 随机分区；
		// 空非 nil 切片会被当作一个确定的 key 哈希到固定分区。
		var key []byte
		if ev.Key != "" {
			key = []byte(ev.Key)
		}
		msgs = append(msgs, segkafka.Message{
			Topic:   topic,
			Key:     key,
			Value:   append([]byte(nil), ev.Payload...), // 拷贝：即使 ctx 超时返回也不受调用方后续修改影响
			Headers: headers,
			Time:    ts,
		})
	}
	// kafka-go 的 WriteMessages 在进入批次重试前会先同步查询分区元数据，若 topic 刚被触发自动创建、
	// 元数据尚未传播完成会立即返回 UnknownTopicOrPartition（不走 Writer.MaxAttempts）。
	// 这里对这一类"元数据尚未就绪"错误做有界退避重试（默认最多等 TopicReadyTimeout，且受 ctx 取消约束）。
	var readyDeadline time.Time
	if d.cfg.Producer.TopicReadyTimeout > 0 {
		readyDeadline = time.Now().Add(d.cfg.Producer.TopicReadyTimeout)
	}
	waitDelay := 50 * time.Millisecond
	for {
		err := d.writer.WriteMessages(ctx, msgs...)
		if err == nil {
			return nil
		}
		if !isUnknownTopicErr(err) || d.cfg.Producer.TopicReadyTimeout < 0 || time.Now().After(readyDeadline) {
			return fmt.Errorf("kafka: write %d messages to topic %q: %w", len(msgs), topic, err)
		}
		if errCtx := ctx.Err(); errCtx != nil {
			return fmt.Errorf("kafka: write to topic %q canceled while waiting for topic metadata: %w", topic, errCtx)
		}
		if !sleepCtx(ctx, waitDelay) {
			return fmt.Errorf("kafka: write to topic %q canceled while waiting for topic metadata: %w", topic, ctx.Err())
		}
		waitDelay *= 2
		if waitDelay > 300*time.Millisecond {
			waitDelay = 300 * time.Millisecond
		}
	}
}

// Consume 启动 req.Members 个消费组成员（各一个 Kafka Reader），并发消费并阻塞直到退出。
// 成员内严格串行：FetchMessage → deliver（含上层扇出与重投循环）→ 若 ack 则 CommitMessages。
//
// Ready 只在 topic 就绪、成员真正开始消费后发出；初始化失败**不发** Ready，直接返回错误。
func (d *Driver) Consume(ctx context.Context, req messaging.ConsumeRequest, deliver messaging.DeliverFunc) error {
	if req.Topic == "" {
		return messaging.ErrInvalidTopic
	}
	if deliver == nil {
		return messaging.ErrNilHandler
	}
	members := req.Members
	if members < 1 {
		members = 1
	}
	group := req.Group
	if group == "" {
		group = messaging.DefaultGroup
	}

	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// 将 Driver 自身生命周期 ctx 合并进来（Driver.Close 也会中断本 Consume）
	stop := context.AfterFunc(d.ctx, cancel)
	defer stop()

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return messaging.ErrClosed
	}
	d.consumeWG.Add(1)
	d.mu.Unlock()
	defer d.consumeWG.Done()

	memberCtx, cancelMembers := context.WithCancel(cctx)
	defer cancelMembers()

	// 在创建 Reader 之前确保物理 topic 已存在且分区已就绪（有独立预算，绝不无限等待）：
	// 避免订阅一个尚不存在的 topic 时 kafka-go 产生"空分区分配"并在其内部卡死不再拉取，
	// 同时保证 Subscribe 返回后 Publish 立即有可用 topic（无需跨请求赌元数据传播时机）。
	if err := d.ensureTopic(cctx, req.Topic); err != nil {
		if cctx.Err() != nil || d.isClosed() {
			return nil // 正常关停（不发 Ready）
		}
		return fmt.Errorf("kafka: topic %q not ready for consumption: %w", req.Topic, err)
	}
	signalReady(req.Ready)

	errs := make([]error, members)
	var wg sync.WaitGroup
	for i := 0; i < members; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = d.runMember(memberCtx, req.Topic, group, deliver)
			if errs[idx] != nil && memberCtx.Err() == nil {
				// 单成员发生不可恢复错误：取消其余成员避免部分僵尸运行
				cancelMembers()
			}
		}(i)
	}

	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if d.isClosed() {
		return messaging.ErrClosed // 与内存驱动对齐：Driver 已关闭导致的退出不是"正常 ctx 取消"
	}
	return nil
}

// ensureTopic 在消费前确保 topic 就绪。Consumer.TopicReadyTimeout > 0 时给出独立预算
// （默认 30s，超时返回错误而不是永久阻塞 Subscribe）；负数表示不等待，探测一次不满足即报错。
func (d *Driver) ensureTopic(ctx context.Context, topic string) error {
	if d.cfg.Consumer.TopicReadyTimeout < 0 {
		parts, err := d.probePartitions(ctx, topic)
		if err != nil {
			return err
		}
		if len(parts) == 0 {
			return errNoPartitions
		}
		return nil
	}
	rctx := ctx
	if d.cfg.Consumer.TopicReadyTimeout > 0 {
		var cancel context.CancelFunc
		rctx, cancel = context.WithTimeout(ctx, d.cfg.Consumer.TopicReadyTimeout)
		defer cancel()
	}
	return d.waitTopic(rctx, topic)
}

func (d *Driver) runMember(ctx context.Context, topic, group string, deliver messaging.DeliverFunc) error {
	var r readerAPI
	defer func() {
		if r != nil {
			_ = r.Close()
		}
	}()

	minBackoff := d.cfg.Consumer.ReconnectMinBackoff
	maxBackoff := d.cfg.Consumer.ReconnectMaxBackoff
	curBackoff := minBackoff
	maxFailures := d.cfg.Consumer.MaxConsecutiveFailures
	fetchFailures := 0
	commitFailures := 0

	for {
		if ctx.Err() != nil || d.isClosed() {
			return nil
		}

		if r == nil {
			nr, err := d.newReader(topic, group)
			if err != nil {
				return err // Reader 构造失败属于不可恢复错误
			}
			r = nr
		}

		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || d.isClosed() {
				return nil // 正常关停
			}
			if isFatalErr(err) {
				return fmt.Errorf("kafka: fatal fetch error (topic %q, group %q): %w", topic, group, err)
			}
			fetchFailures++
			if maxFailures > 0 && fetchFailures > maxFailures {
				return fmt.Errorf("kafka: %d consecutive fetch failures (topic %q, group %q), giving up: %w",
					fetchFailures, topic, group, err)
			}
			if shouldRebuildReader(err) {
				// 只有 Reader 已不可用（被关闭）才重建：其它错误 kafka-go Reader 自己会重连/重平衡，
				// 贸然 Close+重建会触发 leaveGroup/joinGroup，引发组内 rebalance 风暴与重复投递。
				_ = r.Close()
				r = nil
			}
			d.logger.Warn("kafka: fetch message failed, retrying after backoff",
				"topic", topic, "group", group, "err", err, "backoff", curBackoff.String(),
				"consecutive_failures", fetchFailures)
			if !sleepCtx(ctx, jitterBackoff(curBackoff)) {
				return nil
			}
			curBackoff = nextBackoff(curBackoff, maxBackoff)
			continue
		}

		// 成功拉到消息，连接健康：重置退避与拉取失败计数
		curBackoff = minBackoff
		fetchFailures = 0

		ev := toRawEvent(msg)
		if !deliver(ctx, ev) {
			if ctx.Err() != nil || d.isClosed() {
				return nil // 正常关停
			}
			// 消息不可确认：立刻停止推进。绝不能继续拉取并提交后续消息 ——
			// 消费组每个分区只记录最高位移，后续提交会连带提交本条，造成静默丢消息。
			return fmt.Errorf("%w: topic %q partition %d offset %d (group %q)",
				messaging.ErrUnacknowledged, msg.Topic, msg.Partition, msg.Offset, group)
		}

		// 若恰好此刻 ctx 被取消，用短暂独立预算尽力提交刚处理完的消息位移（减少重启后重复消费）
		commitCtx := ctx
		var commitCancel context.CancelFunc
		if ctx.Err() != nil {
			commitCtx, commitCancel = context.WithTimeout(context.WithoutCancel(ctx), d.cfg.Consumer.CommitTimeout)
		} else {
			commitCtx, commitCancel = context.WithTimeout(ctx, d.cfg.Consumer.CommitTimeout)
		}
		cerr := r.CommitMessages(commitCtx, msg)
		commitCancel()
		if cerr != nil {
			if ctx.Err() != nil || d.isClosed() {
				return nil
			}
			if isFatalErr(cerr) {
				return fmt.Errorf("kafka: fatal commit error (topic %q, group %q, partition %d, offset %d): %w",
					topic, group, msg.Partition, msg.Offset, cerr)
			}
			commitFailures++
			if maxFailures > 0 && commitFailures > maxFailures {
				return fmt.Errorf("kafka: %d consecutive commit failures (topic %q, group %q), giving up: %w",
					commitFailures, topic, group, cerr)
			}
			// 提交失败（rebalance / 网络抖动）：记录 Warn 继续；未落盘的位移最坏由下次重平衡重投
			// （at-least-once 允许重复，绝不丢）。连续失败超过上限则返回错误，绝不无限静默重试。
			d.logger.Warn("kafka: commit offset failed, continuing",
				"topic", topic, "partition", msg.Partition, "offset", msg.Offset, "err", cerr,
				"consecutive_failures", commitFailures)
			continue
		}
		commitFailures = 0
	}
}

func toRawEvent(msg segkafka.Message) messaging.RawEvent {
	headers := make(map[string]string, len(msg.Headers))
	id := ""
	for _, h := range msg.Headers {
		v := string(h.Value)
		headers[h.Key] = v
		if h.Key == messaging.HeaderID && id == "" {
			id = v
		}
	}
	if id == "" {
		// 外部系统写入、无 ignite ID 头的消息：用物理位置生成稳定唯一的 ID（跨重投轮保持不变）
		id = fmt.Sprintf("%s:%d:%d", msg.Topic, msg.Partition, msg.Offset)
	}
	return messaging.RawEvent{
		ID:        id,
		Topic:     msg.Topic,
		Key:       string(msg.Key),
		Headers:   headers,
		Payload:   append([]byte(nil), msg.Value...),
		Timestamp: msg.Time,
	}
}

// Ping 检查与 Kafka 集群的连通性及 SASL/TLS 握手（依次尝试所有 broker，任一成功即通过），
// 可直接注册到健康检查。
func (d *Driver) Ping(ctx context.Context) error {
	if d.isClosed() {
		return messaging.ErrClosed
	}
	// 发起一次元数据读取以确保 TLS/SASL 认证与协议交互全部通过
	if err := d.dialAny(ctx, 0, func(conn *segkafka.Conn) error {
		if _, err := conn.Brokers(); err != nil {
			return fmt.Errorf("metadata: %w", err)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("kafka: ping: %w", err)
	}
	return nil
}

// Close 关闭 Driver：停止所有消费循环与共享 Writer。幂等。
//
// 注意：kafka-go 的 Reader.Close 会阻塞等待 leaveGroup 完成，因此本方法可能超出 ctx 预算；
// ctx 到期时返回 ctx.Err()，后台关闭流程继续完成。
func (d *Driver) Close(ctx context.Context) error {
	d.closeOnce.Do(func() {
		go func() {
			defer close(d.closeDone)
			d.mu.Lock()
			d.closed = true
			d.mu.Unlock()

			d.cancel() // 取消 d.ctx → 取消所有活跃 Consume 的 cctx

			doneConsume := make(chan struct{})
			go func() {
				d.consumeWG.Wait()
				close(doneConsume)
			}()
			<-doneConsume

			if err := d.writer.Close(); err != nil {
				d.logger.Warn("kafka: close writer returned error", "err", err)
			}
			// Writer 用字面量构造时 kafka-go 不会替我们关 Transport 的空闲连接
			d.transport.CloseIdleConnections()
		}()
	})
	select {
	case <-d.closeDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *Driver) isClosed() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closed
}

// dialAny 依次尝试所有 broker，任一成功即返回 nil（避免单 broker 故障让健康检查与 topic 探测全挂）。
// perBrokerTimeout > 0 时为每个 broker 单独加预算；<= 0 时完全沿用调用方 ctx。
func (d *Driver) dialAny(ctx context.Context, perBrokerTimeout time.Duration, fn func(conn *segkafka.Conn) error) error {
	var lastErr error
	for _, addr := range d.cfg.Brokers {
		dctx := ctx
		var cancel context.CancelFunc
		if perBrokerTimeout > 0 {
			dctx, cancel = context.WithTimeout(ctx, perBrokerTimeout)
		}
		conn, err := d.dialer.DialContext(dctx, "tcp", addr)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			lastErr = fmt.Errorf("dial broker %s: %w", addr, err)
			continue
		}
		err = fn(conn)
		_ = conn.Close()
		if cancel != nil {
			cancel()
		}
		if err == nil {
			return nil
		}
		lastErr = fmt.Errorf("broker %s: %w", addr, err)
	}
	if lastErr == nil {
		lastErr = errors.New("kafka: no brokers configured")
	}
	return lastErr
}

func nextBackoff(cur, max time.Duration) time.Duration {
	next := cur * 2
	if next > max || next <= 0 {
		return max
	}
	return next
}

func jitterBackoff(d time.Duration) time.Duration {
	// 80%~120% 抖动（用简易纳秒哈希避免引 math/rand 包级状态）
	nanos := time.Now().UnixNano()
	j := 0.8 + float64(nanos%40)/100.0
	if j < 0 {
		j = 1.0
	}
	return time.Duration(float64(d) * j)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// waitTopicReady 阻塞直到物理 topic 在集群上可见且至少有一个分区可用。
// 若前 2 秒内 topic 未出现且 Consumer.AllowAutoTopicCreation 允许（默认跟随 producer 设置），
// 主动发送一次 CreateTopics（分区数与副本因子用 -1 取 broker 默认配置）加速就绪；
// 若集群禁止自动创建且 topic 始终未由外部创建，则持续退避等待直到 ctx 超时/取消
// （预算由 ensureTopic 给出，绝不无限等待）。
func (d *Driver) waitTopicReady(ctx context.Context, topic string) error {
	start := time.Now()
	triggeredCreate := false
	delay := 80 * time.Millisecond

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.isClosed() {
			return messaging.ErrClosed
		}

		parts, err := d.probePartitions(ctx, topic)
		if err == nil && len(parts) > 0 {
			return nil
		}

		// 2s 内未通过 broker 自动创建机制出现 topic，则显式发起一次创建请求（与 broker auto-create 幂等共存）
		if !triggeredCreate && time.Since(start) >= 2*time.Second && d.cfg.Consumer.AllowAutoTopicCreation != nil && *d.cfg.Consumer.AllowAutoTopicCreation {
			triggeredCreate = true
			d.createTopicOnce(ctx, topic)
		}

		if !sleepCtx(ctx, delay) {
			return ctx.Err()
		}
	}
}

func (d *Driver) probePartitions(ctx context.Context, topic string) ([]segkafka.Partition, error) {
	var parts []segkafka.Partition
	err := d.dialAny(ctx, 3*time.Second, func(conn *segkafka.Conn) error {
		p, err := conn.ReadPartitions(topic)
		if err != nil {
			return err
		}
		if len(p) == 0 {
			return errNoPartitions
		}
		parts = p
		return nil
	})
	if err != nil {
		return nil, err
	}
	return parts, nil
}

func (d *Driver) createTopicOnce(ctx context.Context, topic string) {
	err := d.dialAny(ctx, 5*time.Second, func(conn *segkafka.Conn) error {
		err := conn.CreateTopics(segkafka.TopicConfig{
			Topic:             topic,
			NumPartitions:     -1, // -1 = 使用 broker 默认分区数
			ReplicationFactor: -1, // -1 = 使用 broker 默认副本因子
		})
		if err != nil && !errors.Is(err, segkafka.TopicAlreadyExists) {
			return err
		}
		return nil
	})
	if err != nil {
		d.logger.Warn("kafka: explicit CreateTopics failed (will keep waiting for topic)",
			"topic", topic, "err", err)
	}
}

// isFatalErr 判断错误是否不可恢复（认证/授权/协议/配置类）：这类错误重试再久也不会成功，
// 必须立刻返回让上层（messaging → 应用）感知，绝不能变成无限重试循环让进程"装健康"。
func isFatalErr(err error) bool {
	var ke segkafka.Error
	if !errors.As(err, &ke) {
		return false
	}
	switch ke {
	case segkafka.TopicAuthorizationFailed,
		segkafka.GroupAuthorizationFailed,
		segkafka.ClusterAuthorizationFailed,
		segkafka.SASLAuthenticationFailed,
		segkafka.UnsupportedSASLMechanism,
		segkafka.IllegalSASLState,
		segkafka.UnsupportedVersion,
		segkafka.InvalidTopic,
		segkafka.InvalidSessionTimeout,
		segkafka.InvalidReplicationFactor,
		segkafka.UnknownTopicOrPartition: // topic 被删除/不存在：等待不会让它回来
		return true
	}
	return false
}

// shouldRebuildReader：只有 Reader 已不可用（被关闭，返回 io.EOF）时才重建。
func shouldRebuildReader(err error) bool { return errors.Is(err, io.EOF) }

func isUnknownTopicErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, segkafka.UnknownTopicOrPartition) {
		return true
	}
	var we segkafka.WriteErrors
	if errors.As(err, &we) {
		for _, e := range we {
			if errors.Is(e, segkafka.UnknownTopicOrPartition) {
				return true
			}
		}
	}
	var ke segkafka.Error
	if errors.As(err, &ke) && ke == segkafka.UnknownTopicOrPartition {
		return true
	}
	return false
}

// signalReady 非阻塞发送一次就绪信号。
func signalReady(ch chan<- struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}
