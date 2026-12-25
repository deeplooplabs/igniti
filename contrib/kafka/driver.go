package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/deeplooplabs/ignite/contrib/eventbus"
	segkafka "github.com/segmentio/kafka-go"
)

// 编译期断言：*Driver 实现 eventbus.Driver 接口。
var _ eventbus.Driver = (*Driver)(nil)

type readerAPI interface {
	FetchMessage(ctx context.Context) (segkafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...segkafka.Message) error
	Close() error
}

type writerAPI interface {
	WriteMessages(ctx context.Context, msgs ...segkafka.Message) error
	Close() error
}

// Driver 是 Kafka 后端驱动（实现 eventbus.Driver）。
//
// 设计要点：
//   - 每个消费成员 = 一个独立 *kafka.Reader（消费者组成员）+ 一个严格串行的消费循环。
//     同一时刻单成员只有 1 条在途消息，处理完并确认后才 CommitMessages 并拉取下一条 ——
//     因此提交的 offset 必然连续，无需客户端 offset 区间排序/追踪器。
//   - CommitInterval 固定为 0（kafka-go 语义：CommitMessages 同步提交到 broker 并等待结果），
//     绝不出现"handler 完成但位移异步未落盘就宕机"的模糊窗口。
//   - 网络/代理抖动导致的 FetchMessage 错误在成员内部关闭旧 Reader、按指数退避重建后继续消费；
//     重试/重投业务消息由 eventbus 内核统一处理，本驱动从不重投业务消息。
type Driver struct {
	cfg       Config
	logger    *slog.Logger
	transport *segkafka.Transport
	dialer    *segkafka.Dialer

	writer    writerAPI
	newReader func(topic, group string) readerAPI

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

// New 创建 Kafka Driver。参数做同步校验（Brokers 非空、认证算法合法、TLS CA 证书可读且有效），
// 但不立即连接 broker（惰性连接；需要启动即确认连通性时可显式调用 Ping(ctx)）。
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
		Addr:                   segkafka.TCP(nc.Brokers...),
		Topic:                  "", // 按每条消息的 Topic 字段发送，跨 topic 共享同一 Writer（官方推荐用法）
		Balancer:               &segkafka.Murmur2Balancer{Consistent: true},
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

	d.newReader = func(topic, group string) readerAPI {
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
		return segkafka.NewReader(rc) // *segkafka.Reader 满足 readerAPI
	}
	return d, nil
}

// Publish 把事件批量写入对应物理 topic。events 为空直接返回 nil。
// 同步等待 broker 按 RequiredAcks 确认（受 ctx 超时/取消约束）。
func (d *Driver) Publish(ctx context.Context, topic string, events ...eventbus.RawEvent) error {
	if topic == "" {
		return eventbus.ErrInvalidTopic
	}
	if len(events) == 0 {
		return nil
	}
	if d.isClosed() {
		return eventbus.ErrClosed
	}
	msgs := make([]segkafka.Message, 0, len(events))
	for _, ev := range events {
		headers := make([]segkafka.Header, 0, len(ev.Headers)+1)
		hasIDHeader := false
		for k, v := range ev.Headers {
			headers = append(headers, segkafka.Header{Key: k, Value: []byte(v)})
			if k == eventbus.HeaderID {
				hasIDHeader = true
			}
		}
		if !hasIDHeader && ev.ID != "" {
			headers = append(headers, segkafka.Header{Key: eventbus.HeaderID, Value: []byte(ev.ID)})
		}
		ts := ev.Timestamp
		if ts.IsZero() {
			ts = time.Now()
		}
		msgs = append(msgs, segkafka.Message{
			Topic:   topic,
			Key:     []byte(ev.Key),
			Value:   append([]byte(nil), ev.Payload...), // 拷贝：即使 ctx 超时返回也不受调用方后续修改影响
			Headers: headers,
			Time:    ts,
		})
	}
	// kafka-go 的 WriteMessages 在进入批次重试前会先同步查询分区元数据，若 topic 刚被触发自动创建、
	// 元数据尚未传播完成会立即返回 UnknownTopicOrPartition（不走 Writer.MaxAttempts）。
	// 这里对这一类“元数据尚未就绪”错误做有界退避重试（默认最多等 TopicReadyTimeout，且受 ctx 取消约束）。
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
func (d *Driver) Consume(ctx context.Context, req eventbus.ConsumeRequest, deliver eventbus.DeliverFunc) error {
	if req.Topic == "" {
		return eventbus.ErrInvalidTopic
	}
	if deliver == nil {
		return eventbus.ErrNilHandler
	}
	members := req.Members
	if members < 1 {
		members = 1
	}
	group := req.Group
	if group == "" {
		group = eventbus.DefaultGroup
	}

	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// 将 Driver 自身生命周期 ctx 合并进来（Driver.Close 也会中断本 Consume）
	stop := context.AfterFunc(d.ctx, cancel)
	defer stop()

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return eventbus.ErrClosed
	}
	d.consumeWG.Add(1)
	d.mu.Unlock()
	defer d.consumeWG.Done()

	memberCtx, cancelMembers := context.WithCancel(cctx)
	defer cancelMembers()

	// 在创建 Reader 之前确保物理 topic 已存在且分区已就绪：
	// 避免订阅一个尚不存在的 topic 时 kafka-go 产生"空分区分配"并在其内部卡死不再拉取，
	// 同时保证 Subscribe 返回后 Publish 立即有可用 topic（无需跨请求赌元数据传播时机）。
	if err := d.waitTopicReady(cctx, req.Topic); err != nil {
		if cctx.Err() != nil || d.isClosed() {
			signalReady(req.Ready)
			return nil
		}
		signalReady(req.Ready)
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
				// 单成员发生不可恢复错误（如 Reader 构造失败）：取消其余成员避免部分僵尸运行
				cancelMembers()
			}
		}(i)
	}

	wg.Wait()
	return errors.Join(errs...)
}

func (d *Driver) runMember(ctx context.Context, topic, group string, deliver eventbus.DeliverFunc) (retErr error) {
	var r readerAPI
	defer func() {
		if r != nil {
			_ = r.Close()
		}
	}()

	minBackoff := d.cfg.Consumer.ReconnectMinBackoff
	maxBackoff := d.cfg.Consumer.ReconnectMaxBackoff
	curBackoff := minBackoff

	for {
		if ctx.Err() != nil || d.isClosed() {
			return nil
		}

		if r == nil {
			r = d.newReader(topic, group)
		}

		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || d.isClosed() {
				return nil // 正常关停
			}
			// 可恢复网络/broker/重平衡错误：关闭当前 Reader，退避后重建新的消费者成员
			_ = r.Close()
			r = nil
			if ctx.Err() != nil {
				return nil
			}
			d.logger.Warn("kafka: fetch message failed, rebuilding consumer after backoff",
				"topic", topic, "group", group, "err", err, "backoff", curBackoff.String())
			if !sleepCtx(ctx, jitterBackoff(curBackoff)) {
				return nil
			}
			curBackoff = nextBackoff(curBackoff, maxBackoff)
			continue
		}

		// 成功拉到消息，连接健康：重置退避
		curBackoff = minBackoff

		ev := toRawEvent(msg)
		ack := deliver(ctx, ev)
		if ack {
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
				// 提交失败（如 rebalance 或网络抖动）：记录 Warn 继续；未提交位移的消息最坏情况由下次重平衡重投（at-least-once 允许重复，绝不丢）
				d.logger.Warn("kafka: commit offset failed, continuing",
					"topic", topic, "partition", msg.Partition, "offset", msg.Offset, "err", cerr)
			}
		}

		if ctx.Err() != nil || d.isClosed() {
			return nil
		}
	}
}

func toRawEvent(msg segkafka.Message) eventbus.RawEvent {
	headers := make(map[string]string, len(msg.Headers))
	id := ""
	for _, h := range msg.Headers {
		v := string(h.Value)
		headers[h.Key] = v
		if h.Key == eventbus.HeaderID && id == "" {
			id = v
		}
	}
	if id == "" {
		// 外部系统写入、无 ignite ID 头的消息：用物理位置生成稳定唯一的 ID（跨重投轮保持不变）
		id = fmt.Sprintf("%s:%d:%d", msg.Topic, msg.Partition, msg.Offset)
	}
	return eventbus.RawEvent{
		ID:        id,
		Topic:     msg.Topic,
		Key:       string(msg.Key),
		Headers:   headers,
		Payload:   append([]byte(nil), msg.Value...),
		Timestamp: msg.Time,
	}
}

// Ping 检查与 Kafka 集群（首个 broker）的连通性及 SASL/TLS 握手，可直接注册到健康检查。
func (d *Driver) Ping(ctx context.Context) error {
	if d.isClosed() {
		return eventbus.ErrClosed
	}
	conn, err := d.dialer.DialContext(ctx, "tcp", d.cfg.Brokers[0])
	if err != nil {
		return fmt.Errorf("kafka: ping dial broker %s: %w", d.cfg.Brokers[0], err)
	}
	defer conn.Close()
	// 发起一次元数据读取以确保 TLS/SASL 认证与协议交互全部通过
	if _, err := conn.Brokers(); err != nil {
		return fmt.Errorf("kafka: ping metadata from %s: %w", d.cfg.Brokers[0], err)
	}
	return nil
}

// Close 关闭 Driver：停止所有消费循环与共享 Writer。幂等。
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
// 若前 2 秒内 topic 未出现且 Producer.AllowAutoTopicCreation 允许（默认 true），
// 主动发送一次 CreateTopics（分区数与副本因子用 -1 取 broker 默认配置）加速就绪；
// 若集群禁止自动创建且 topic 始终未由外部创建，则持续退避等待直到 ctx 超时/取消。
func (d *Driver) waitTopicReady(ctx context.Context, topic string) error {
	start := time.Now()
	triggeredCreate := false
	delay := 80 * time.Millisecond

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.isClosed() {
			return eventbus.ErrClosed
		}

		parts, err := d.probePartitions(ctx, topic)
		if err == nil && len(parts) > 0 {
			return nil
		}

		// 2s 内未通过 broker 自动创建机制出现 topic，则显式发起一次创建请求（与 broker auto-create 幂等共存）
		if !triggeredCreate && time.Since(start) >= 2*time.Second && *d.cfg.Producer.AllowAutoTopicCreation {
			triggeredCreate = true
			d.createTopicOnce(ctx, topic)
		}

		if !sleepCtx(ctx, delay) {
			return ctx.Err()
		}
	}
}

func (d *Driver) probePartitions(ctx context.Context, topic string) ([]segkafka.Partition, error) {
	dctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	conn, err := d.dialer.DialContext(dctx, "tcp", d.cfg.Brokers[0])
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return conn.ReadPartitions(topic)
}

func (d *Driver) createTopicOnce(ctx context.Context, topic string) {
	dctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := d.dialer.DialContext(dctx, "tcp", d.cfg.Brokers[0])
	if err != nil {
		return
	}
	defer conn.Close()
	err = conn.CreateTopics(segkafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     -1, // -1 = 使用 broker 默认分区数
		ReplicationFactor: -1, // -1 = 使用 broker 默认副本因子
	})
	if err != nil && !errors.Is(err, segkafka.TopicAlreadyExists) {
		d.logger.Warn("kafka: explicit CreateTopics returned error (will keep waiting for topic)",
			"topic", topic, "err", err)
	}
}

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
