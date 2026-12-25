package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/deeplooplabs/ignite/contrib/messaging"
	segkafka "github.com/segmentio/kafka-go"
)

// errNoPartitions 表示 topic 尚未在集群上可见（没有任何分区）。
var errNoPartitions = errors.New("kafka: topic has no partitions yet")

// Receiver 是基于 kafka-go Reader 的单物理 topic 消费泵，实现 messaging.Receiver 与 messaging.PartitionedReceiver。
//
// 职责：只负责拉取、会话/重平衡、绑定确认句柄、登记连续前缀位点与退避恢复；不感知业务 handler、
// 并发 worker 数、顺序模式、AckMode 或排空窗口（全部由核心 SubscriberManager 决定）。
type Receiver struct {
	client *Client
	cfg    ConsumerConfig

	// closing 是确认的失效边界：置位后的 Ack/Nack 为 no-op 且返回 nil。原子量供热路径读取。
	closing atomic.Bool

	mu         sync.Mutex
	recvCalled bool
	sess       *readSession
}

var (
	_ messaging.Receiver            = (*Receiver)(nil)
	_ messaging.PartitionedReceiver = (*Receiver)(nil)
)

// NewReceiver 创建消费泵并校验配置（Group 必填非空、session/heartbeat 参数自洽等）。构造时不连接 broker。
func (c *Client) NewReceiver(cfg ConsumerConfig) (*Receiver, error) {
	ccfg, err := resolveConsumer(cfg)
	if err != nil {
		return nil, err
	}
	r := &Receiver{client: c, cfg: ccfg}
	if err := c.registerReceiver(r); err != nil {
		return nil, err
	}
	return r, nil
}

// Partitioned 声明分区能力：每条消息的 Message.Partition 都是实际 Kafka 分区号。
func (r *Receiver) Partitioned() bool { return true }

// Receive 启动一次消费会话并返回按拉取顺序排列的消息流（同分区严格按 offset 顺序）。
// 同一 Receiver 实例只允许调用一次 Receive。
func (r *Receiver) Receive(ctx context.Context) (<-chan *messaging.Message, <-chan error, error) {
	if ctx == nil {
		return nil, nil, errors.New("kafka: nil context")
	}
	r.mu.Lock()
	if r.closing.Load() || ctx.Err() != nil {
		r.mu.Unlock()
		mc, ec := closedStreamChannels()
		return mc, ec, nil
	}
	if r.recvCalled {
		r.mu.Unlock()
		return nil, nil, errors.New("kafka: Receive can only be called once per Receiver")
	}
	r.recvCalled = true
	r.mu.Unlock()

	// 有界等待物理 topic 可见且至少有一个分区：避免 kafka-go Reader 在 topic 不存在时建立空分区
	// generation 后永久不拉取的已知坑；等待受 TopicReadyTimeout 与 ctx 双重预算约束。
	if err := r.ensureTopic(ctx); err != nil {
		if ctx.Err() != nil || r.closing.Load() {
			mc, ec := closedStreamChannels()
			return mc, ec, nil
		}
		return nil, nil, fmt.Errorf("kafka: topic %q not ready for consumption (group %q): %w", r.cfg.Topic, r.cfg.Group, err)
	}

	reader, err := r.client.openReader(r.readerConfig())
	if err != nil {
		if ctx.Err() != nil || r.closing.Load() {
			mc, ec := closedStreamChannels()
			return mc, ec, nil
		}
		return nil, nil, err
	}

	pumpCtx, cancel := context.WithCancel(ctx)
	tr := newOffsetTracker()
	s := &readSession{
		reader:    reader,
		tracker:   tr,
		committer: newOffsetCommitter(tr, commitFunc(reader, r.cfg.Topic, r.cfg.Group), r.cfg.CommitInterval, r.cfg.CommitTimeout, r.client.logger),
		cancel:    cancel,
		pumpDone:  make(chan struct{}),
		closeDone: make(chan struct{}),
	}

	r.mu.Lock()
	if r.closing.Load() || ctx.Err() != nil {
		// 启动段被 Close 或 ctx 取消打断：Close 没有看到本会话，刚创建的 Reader 由这里释放。
		r.mu.Unlock()
		cancel()
		_ = reader.Close()
		mc, ec := closedStreamChannels()
		return mc, ec, nil
	}
	r.sess = s
	r.mu.Unlock()

	msgCh := make(chan *messaging.Message) // 无缓冲：由核心派发器控制背压
	errCh := make(chan error, 1)           // 缓冲 1：引擎写错误绝不阻塞
	// 提交循环与泵都用 pumpCtx：停止后进入排空阶段不再有周期提交，窗口内完成的 Ack 全部留给
	// Close 在排空后执行的最后一次 Flush 提交。
	go s.committer.Run(pumpCtx)
	go func() {
		r.pump(pumpCtx, s, msgCh, errCh)
		// 契约顺序：泵退出路径上先关消息通道、再关错误通道、最后关 pumpDone。
		close(msgCh)
		close(errCh)
		close(s.pumpDone)
	}()
	return msgCh, errCh, nil
}

func (r *Receiver) readerConfig() segafkaConfig {
	return segafkaConfig{
		Brokers:               r.client.cfg.Brokers,
		GroupID:               r.cfg.Group,
		Topic:                 r.cfg.Topic,
		Dialer:                r.client.dialer,
		StartOffset:           startOffsetOf(r.cfg.StartOffset),
		CommitInterval:        0, // 固定 0：CommitMessages 同步等待 broker 应答，消除异步提交模糊窗口
		MinBytes:              r.cfg.MinBytes,
		MaxBytes:              r.cfg.MaxBytes,
		MaxWait:               r.cfg.MaxWait,
		HeartbeatInterval:     r.cfg.HeartbeatInterval,
		SessionTimeout:        r.cfg.SessionTimeout,
		RebalanceTimeout:      r.cfg.RebalanceTimeout,
		WatchPartitionChanges: true,
		Logger:                kafkaLogger{l: r.client.logger, level: slog.LevelDebug},
		ErrorLogger:           kafkaLogger{l: r.client.logger, level: slog.LevelWarn},
	}
}

// Close 停止会话、冲刷剩余连续位点并关闭 Reader。必须由核心在排空完成后调用（SubscriberManager 保证）。
//
// 顺序固定且不可颠倒：置 closing（后续 Ack 失效）→ 停泵并等泵退出 → 停周期提交循环 →
// 做最后一次 Flush 提交连续前缀 → 关闭 Reader 退组（Reader 必须活到最后一次 Flush 之后）。
// 首个调用者拿到真实关闭错误，后到者等完成后返回 nil（关闭错误只报告一次）；ctx 到期返回 ctx.Err()，
// 后台关闭流程继续完成。
func (r *Receiver) Close(ctx context.Context) error {
	if ctx == nil {
		return errors.New("kafka: nil context")
	}
	r.closing.Store(true) // 第一步置 closing：此后 Ack/Nack 一律 no-op
	r.client.removeReceiver(r)

	r.mu.Lock()
	s := r.sess
	r.mu.Unlock()
	if s == nil {
		// 从未启动；或 Receive 尚在启动段，启动段看到 closing 后自行释放未交付的 Reader。
		return nil
	}
	return s.close(ctx)
}

type readSession struct {
	reader      readerAPI
	tracker     *offsetTracker
	committer   *offsetCommitter
	commitBatch time.Duration
	cancel      context.CancelFunc
	pumpDone    chan struct{}

	closeOnce sync.Once
	closeDone chan struct{}
	closeErr  error
}

func (s *readSession) close(ctx context.Context) error {
	leader := false
	s.closeOnce.Do(func() {
		leader = true
		go func() {
			// closeErr 在 close(s.closeDone) 之前写入，读方在 <-s.closeDone 之后读，channel 建立 happens-before。
			s.closeErr = s.shutdown()
			close(s.closeDone)
		}()
	})
	select {
	case <-s.closeDone:
		if leader {
			return s.closeErr
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *readSession) shutdown() error {
	commitTimeout := s.committer.timeout
	s.cancel() // 停止泵（pumpCtx 取消，FetchMessage 与退避 sleep 立即退出）
	select {
	case <-s.pumpDone:
	case <-time.After(10 * time.Second):
	}

	// 停周期提交：Run 内正在进行的提交使用 pumpCtx（已取消），立即中断退出，未提交位移留在 committer 里。
	s.committer.Stop()

	// 最后一次提交在泵与周期提交都停止后执行，覆盖排空窗口内完成的全部 Ack。
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), commitTimeout)
	flushErr := s.committer.Flush(flushCtx)
	cancelFlush()

	// Reader 活到最后一次 Flush 之后；Close（退组）用 goroutine + 超时兜底，避免 broker 慢响应无限期挂住。
	readerDone := make(chan struct{})
	go func() {
		_ = s.reader.Close()
		close(readerDone)
	}()
	timer := time.NewTimer(commitTimeout)
	defer timer.Stop()
	select {
	case <-readerDone:
	case <-timer.C:
		if flushErr != nil {
			return errors.Join(flushErr, errors.New("kafka: timed out closing reader"))
		}
		return errors.New("kafka: timed out closing reader")
	}
	return flushErr
}

func (r *Receiver) pump(pumpCtx context.Context, s *readSession, msgCh chan<- *messaging.Message, errCh chan<- error) {
	backoff := r.cfg.ReconnectMinBackoff
	maxBackoff := r.cfg.ReconnectMaxBackoff
	for {
		km, err := s.reader.FetchMessage(pumpCtx)
		if err != nil {
			if pumpCtx.Err() != nil {
				return // 正常停止：ctx 取消导致的拉取退出不上报错误
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
				// Reader 只在我们 Close 里关闭且晚于泵退出：走到这里说明 Reader 被外部意外关闭，无法继续拉取。
				reportStreamError(errCh, fmt.Errorf("kafka: reader for topic %q (group %q) closed unexpectedly: %w", r.cfg.Topic, r.cfg.Group, err))
				return
			}
			if isFatalErr(err) {
				// 认证/授权/协议配置类错误重试再久也不会成功：立即经 errCh 上报，让订阅明确失败而不是假健康空转。
				reportStreamError(errCh, fmt.Errorf("kafka: fatal fetch error (topic %q, group %q): %w", r.cfg.Topic, r.cfg.Group, err))
				return
			}
			// 其余（broker 暂时不可达、rebalance、coordinator 未就绪、topic 尚未创建等）属正常运维事件：
			// 内部退避重试并打 WARN，订阅不退出，绝不因短暂断连重启整个应用。
			// 非 EOF 错误绝不重建 Reader，避免 leave/joinGroup 风暴。
			r.client.logger.Warn("kafka: fetch message failed, retrying with backoff",
				"topic", r.cfg.Topic, "group", r.cfg.Group, "err", err, "backoff", backoff.String())
			if !sleepCtx(pumpCtx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, maxBackoff)
			continue
		}
		backoff = r.cfg.ReconnectMinBackoff

		msg := fromKafkaMessage(km)
		entry := s.tracker.Dispatch(km.Partition, km.Offset)
		msg.SetAcknowledger(&recordAck{recv: r, session: s, entry: entry})
		select {
		case msgCh <- msg:
		case <-pumpCtx.Done():
			return // 已登记未交付的记录保持未 Ack，位点不会提交它，重启后重投
		}
	}
}

type recordAck struct {
	recv    *Receiver
	session *readSession
	entry   *trackEntry
}

func (a *recordAck) Ack(context.Context) error {
	if a.recv.closing.Load() {
		return nil
	}
	if a.session.tracker.Done(a.entry) {
		a.session.committer.Notify()
	}
	return nil
}

// Nack 不改变位点：Kafka 的重投由"不提交该条位点并结束会话（或重平衡）"表达，确认决策由核心 Ack 协议接管。
func (a *recordAck) Nack(context.Context) error { return nil }

func (r *Receiver) ensureTopic(ctx context.Context) error {
	timeout := r.cfg.TopicReadyTimeout
	if timeout < 0 {
		return r.probeOnce(ctx)
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	triggeredCreate := false
	delay := 80 * time.Millisecond
	for {
		if err := rctx.Err(); err != nil {
			return err
		}
		if err := r.probeOnce(rctx); err == nil {
			return nil
		}
		if !triggeredCreate && time.Since(start) >= 2*time.Second && *r.cfg.AllowAutoTopicCreation {
			triggeredCreate = true
			r.client.createTopic(rctx, r.cfg.Topic)
		}
		if !sleepCtx(rctx, delay) {
			return rctx.Err()
		}
		delay *= 2
		if delay > 500*time.Millisecond {
			delay = 500 * time.Millisecond
		}
	}
}

func (r *Receiver) probeOnce(ctx context.Context) error {
	parts, err := r.client.probePartitions(ctx, r.cfg.Topic)
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		return errNoPartitions
	}
	return nil
}

func (c *Client) probePartitionsReal(ctx context.Context, topic string) ([]segkafka.Partition, error) {
	// 不能用 conn.ReadPartitions：kafka-go v0.4.51 在协议 v6 中把 AllowAutoTopicCreation 写死为 true，
	// 会把探测变成"隐式自动建 topic"！Client.Metadata 未设置该字段（默认 false），只读不建。
	// 同时复用 c.transport 保证 SASL / TLS / ClientID 配置生效。
	var lastErr error
	for _, addr := range c.cfg.Brokers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		kc := &segkafka.Client{
			Addr:      segkafka.TCP(addr),
			Timeout:   3 * time.Second,
			Transport: c.transport,
		}
		res, err := kc.Metadata(ctx, &segkafka.MetadataRequest{Topics: []string{topic}})
		if err != nil {
			lastErr = err
			continue
		}
		for _, t := range res.Topics {
			if t.Name != topic {
				continue
			}
			if t.Error != nil && !errors.Is(t.Error, segkafka.UnknownTopicOrPartition) {
				return nil, fmt.Errorf("kafka: topic %q metadata error: %w", topic, t.Error)
			}
			if len(t.Partitions) == 0 {
				return nil, errNoPartitions
			}
			return t.Partitions, nil
		}
		return nil, errNoPartitions
	}
	if lastErr == nil {
		lastErr = ErrNoBrokers
	}
	return nil, lastErr
}

func (c *Client) createTopicReal(ctx context.Context, topic string) error {
	err := c.dialAny(ctx, 5*time.Second, func(conn *segkafka.Conn) error {
		err := conn.CreateTopics(segkafka.TopicConfig{
			Topic:             topic,
			NumPartitions:     -1,
			ReplicationFactor: -1,
		})
		if err != nil && !errors.Is(err, segkafka.TopicAlreadyExists) {
			return err
		}
		return nil
	})
	if err != nil {
		c.logger.Warn("kafka: explicit CreateTopics failed, keep waiting for topic", "topic", topic, "err", err)
	}
	return err
}

func fromKafkaMessage(m segkafka.Message) *messaging.Message {
	headers := make(messaging.Headers, len(m.Headers))
	for _, h := range m.Headers {
		headers[h.Key] = string(h.Value)
	}
	return &messaging.Message{
		Key:       string(m.Key),
		Payload:   append([]byte(nil), m.Value...),
		Headers:   headers,
		Partition: int32(m.Partition),
		Metadata: map[string]any{
			MetaTopic:     m.Topic,
			MetaPartition: int32(m.Partition),
			MetaOffset:    m.Offset,
			MetaTimestamp: m.Time,
		},
	}
}

func commitFunc(reader readerAPI, topic, group string) func(context.Context, map[int32]int64) error {
	return func(ctx context.Context, nextByPartition map[int32]int64) error {
		msgs := make([]segkafka.Message, 0, len(nextByPartition))
		for p, next := range nextByPartition {
			// kafka-go 按"消息 offset + 1"提交位点：传 next-1 即可把提交位置推进到 next。
			msgs = append(msgs, segkafka.Message{Topic: topic, Partition: int(p), Offset: next - 1})
		}
		if err := reader.CommitMessages(ctx, msgs...); err != nil {
			return fmt.Errorf("commit offsets for topic %q group %q: %w", topic, group, err)
		}
		return nil
	}
}

// isFatalErr 判断拉取错误是否属于"重试再久也不会成功"的配置/认证/协议类致命错误。
// 注意：UnknownTopicOrPartition 不在其中——topic 未创建/正在创建是可恢复的运维状态，应退避等待。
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
		segkafka.InvalidReplicationFactor:
		return true
	}
	return false
}

func reportStreamError(errCh chan<- error, err error) {
	select {
	case errCh <- err:
	default:
	}
}

func closedStreamChannels() (<-chan *messaging.Message, <-chan error) {
	mc := make(chan *messaging.Message)
	ec := make(chan error)
	close(mc)
	close(ec)
	return mc, ec
}

func nextBackoff(cur, maxB time.Duration) time.Duration {
	next := cur * 2
	if next > maxB || next <= 0 {
		return maxB
	}
	return next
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
