package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/deeplooplabs/ignite/contrib/messaging"
	segkafka "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
)

// Broker 是显式的 Kafka 连接与句柄工厂。
//
//   - 持有共享的 kafka.Transport 与 Dialer（配置相同的 Sender 由此共享底层连接，无包级全局池）；
//   - 通过 NewSender / NewReceiver 创建绑定单个物理 topic 的句柄，供上层 Publishers / Subscriptions 组装接管；
//   - Close(ctx) 关闭所有仍存活的派生句柄并释放 Transport 空闲连接，可注册到 ignite.WithClosers 或 defer。
type Broker struct {
	cfg       Config
	tlsCfg    *tls.Config
	saslMech  sasl.Mechanism
	logger    *slog.Logger // 非 nil（未注入时为 slog.Default()，从不修改它）
	transport *segkafka.Transport
	dialer    *segkafka.Dialer

	// 测试接缝（内部测试可替换，生产代码固定走真实实现）
	openReader      func(segafkaConfig) (readerAPI, error)
	openWriter      func(ProducerConfig, *segkafka.Transport) writerAPI
	probePartitions func(ctx context.Context, topic string) ([]segkafka.Partition, error)

	mu        sync.Mutex
	closed    bool
	senders   map[*Sender]struct{}
	receivers map[*Receiver]struct{}

	closeOnce sync.Once
	closeDone chan struct{}
}

// segafkaConfig 是 kafka-go ReaderConfig 的别名，便于测试接缝签名简短。
type segafkaConfig = segkafka.ReaderConfig

type readerAPI interface {
	FetchMessage(ctx context.Context) (segkafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...segkafka.Message) error
	Close() error
}

type writerAPI interface {
	WriteMessages(ctx context.Context, msgs ...segkafka.Message) error
	Close() error
}

// Option 配置 Broker。
type Option func(*Broker)

// WithLogger 设置驱动日志记录器。未注入（不传或传 nil）时读 slog.Default()，从不修改它。
// kafka-go 自身的 Logger / ErrorLogger 也会桥接到它上面。
func WithLogger(l *slog.Logger) Option {
	return func(b *Broker) {
		if l != nil {
			b.logger = l
		}
	}
}

// NewBroker 创建 Kafka Broker 并同步校验连接、认证与 TLS CA 参数，不立即连接 broker（惰性连接；
// 需要启动即确认集群连通时显式调用 Ping(ctx) 或把 broker.Ping 注册进 ignite.Health）。
func NewBroker(cfg Config, opts ...Option) (*Broker, error) {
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

	b := &Broker{
		cfg:       nc,
		tlsCfg:    tlsCfg,
		saslMech:  saslMech,
		logger:    slog.Default(), // 未注入时读 slog.Default()；WithLogger(nil) 视为未注入
		senders:   make(map[*Sender]struct{}),
		receivers: make(map[*Receiver]struct{}),
		closeDone: make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}

	// MetadataTTL 必须显式设置：kafka-go 零值默认缓存 negative metadata 6 秒，topic 自动创建后重试会
	// 一直读到过期的 UnknownTopic。这里设为 3s。
	b.transport = &segkafka.Transport{
		ClientID:    nc.ClientID,
		DialTimeout: nc.DialTimeout,
		IdleTimeout: 60 * time.Second,
		MetadataTTL: 3 * time.Second,
		TLS:         tlsCfg,
		SASL:        saslMech,
	}
	b.dialer = &segkafka.Dialer{
		Timeout:       nc.DialTimeout,
		DualStack:     true,
		ClientID:      nc.ClientID,
		TLS:           tlsCfg,
		SASLMechanism: saslMech,
	}

	b.openReader = func(rc segafkaConfig) (r readerAPI, err error) {
		defer func() {
			if p := recover(); p != nil {
				r, err = nil, fmt.Errorf("kafka: build reader for topic %q group %q: %v", rc.Topic, rc.GroupID, p)
			}
		}()
		return segkafka.NewReader(rc), nil
	}
	b.openWriter = func(pcfg ProducerConfig, tr *segkafka.Transport) writerAPI {
		return &segkafka.Writer{
			Addr:                   segkafka.TCP(b.cfg.Brokers...),
			Topic:                  "", // 按每条消息的 Topic 字段写入，Writer 绑定与 Topic 覆盖均明确
			Balancer:               &segkafka.Murmur2Balancer{},
			RequiredAcks:           segkafka.RequiredAcks(pcfg.RequiredAcks),
			BatchSize:              pcfg.BatchSize,
			BatchBytes:             pcfg.BatchBytes,
			BatchTimeout:           pcfg.BatchTimeout,
			MaxAttempts:            pcfg.MaxAttempts,
			WriteBackoffMin:        pcfg.WriteBackoffMin,
			WriteBackoffMax:        pcfg.WriteBackoffMax,
			WriteTimeout:           pcfg.WriteTimeout,
			Compression:            compressionOf(pcfg.Compression),
			AllowAutoTopicCreation: pcfg.AllowAutoTopicCreation,
			Transport:              tr,
			Logger:                 kafkaLogger{l: b.logger, level: slog.LevelDebug},
			ErrorLogger:            kafkaLogger{l: b.logger, level: slog.LevelWarn},
		}
	}
	b.probePartitions = b.probePartitionsReal
	return b, nil
}

// Ping 检查与 Kafka 集群的连通性及认证握手（依次尝试所有 broker，任一成功即通过）。
func (b *Broker) Ping(ctx context.Context) error {
	if ctx == nil {
		return errors.New("kafka: nil context")
	}
	if b.isClosed() {
		return messaging.ErrClosed
	}
	if err := b.dialAny(ctx, 0, func(conn *segkafka.Conn) error {
		if _, err := conn.Brokers(); err != nil {
			return fmt.Errorf("kafka: metadata: %w", err)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("kafka: ping: %w", err)
	}
	return nil
}

// Close 关闭全部仍存活的派生 Sender/Receiver，并关闭 Transport 空闲连接。
// 尊重 ctx 预算（预算到期返回 ctx.Err()，后台关闭继续完成）；幂等且并发安全。
// 派生 Sender/Receiver 的关闭错误由各自 Close 的首个调用者报告，这里不上报。
func (b *Broker) Close(ctx context.Context) error {
	if b == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("kafka: nil context")
	}
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		senders := make([]*Sender, 0, len(b.senders))
		for s := range b.senders {
			senders = append(senders, s)
		}
		receivers := make([]*Receiver, 0, len(b.receivers))
		for r := range b.receivers {
			receivers = append(receivers, r)
		}
		b.mu.Unlock()

		go func() {
			// 无论关闭流程是否 panic，都要放行等待方（否则后续 Close 只能等 ctx 到期）。
			defer close(b.closeDone)
			defer func() {
				if p := recover(); p != nil {
					b.logger.Error("kafka: close panicked", "panic", p, "stack", string(debug.Stack()))
				}
			}()
			var wg sync.WaitGroup
			for _, s := range senders {
				wg.Add(1)
				go func(s *Sender) {
					defer wg.Done()
					_ = s.Close(ctx)
				}(s)
			}
			for _, r := range receivers {
				wg.Add(1)
				go func(r *Receiver) {
					defer wg.Done()
					_ = r.Close(ctx)
				}(r)
			}
			wg.Wait()
			b.transport.CloseIdleConnections()
		}()
	})
	select {
	case <-b.closeDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Broker) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

func (b *Broker) registerSender(s *Sender) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return messaging.ErrClosed
	}
	b.senders[s] = struct{}{}
	return nil
}

func (b *Broker) removeSender(s *Sender) {
	b.mu.Lock()
	delete(b.senders, s)
	b.mu.Unlock()
}

func (b *Broker) registerReceiver(r *Receiver) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return messaging.ErrClosed
	}
	b.receivers[r] = struct{}{}
	return nil
}

func (b *Broker) removeReceiver(r *Receiver) {
	b.mu.Lock()
	delete(b.receivers, r)
	b.mu.Unlock()
}

func (b *Broker) dialAny(ctx context.Context, perBrokerTimeout time.Duration, fn func(conn *segkafka.Conn) error) error {
	var lastErr error
	for _, addr := range b.cfg.Brokers {
		dctx := ctx
		var cancel context.CancelFunc
		if perBrokerTimeout > 0 {
			dctx, cancel = context.WithTimeout(ctx, perBrokerTimeout)
		}
		conn, err := b.dialer.DialContext(dctx, "tcp", addr)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			lastErr = fmt.Errorf("kafka: dial broker %s: %w", addr, err)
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
		lastErr = fmt.Errorf("kafka: broker %s: %w", addr, err)
	}
	if lastErr == nil {
		lastErr = ErrNoBrokers
	}
	return lastErr
}

// kafkaLogger 把 kafka-go 的 Printf 桥接到 slog。
type kafkaLogger struct {
	l     *slog.Logger
	level slog.Level
}

func (l kafkaLogger) Printf(format string, args ...any) {
	if l.l == nil || !l.l.Enabled(context.Background(), l.level) {
		return
	}
	l.l.Log(context.Background(), l.level, fmt.Sprintf(format, args...))
}
