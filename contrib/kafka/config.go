// Package kafka 基于 github.com/segmentio/kafka-go 实现 messaging.Sender 与 messaging.Receiver。
//
// 配置与分层原则：
//   - Client 显式持有到一组 Kafka 集群的连接与认证配置（Transport / Dialer）。需要多集群就建多个 Client。
//     同一个 Client 派生出的多个 Sender 共享底层 Transport，但各自持有独立 Writer、绑定单个物理 topic；
//     不使用任何包级全局连接池，也不读写 slog.Default / 环境变量。
//   - ConsumerConfig.Group 在构造 Receiver 时必填并固定；并发度、顺序模式与排空超时不是引擎参数，
//     由核心订阅选项（WithConcurrency / WithOrdering / WithDrainTimeout）决定。
//   - 投递保证：消费端位点只提交"连续已确认前缀"，最终冲刷在核心排空完成之后、关闭会话之前执行；
//     可恢复的拉取失败在泵内退避重试，认证/授权/协议类致命错误经错误流立即上报。
package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	segkafka "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"
)

// 配置哨兵错误（均可用 errors.Is 判断）。运行期关闭统一返回 messaging.ErrClosed。
var (
	ErrNoBrokers     = errors.New("kafka: at least one broker is required")
	ErrTopicRequired = errors.New("kafka: physical topic is required")
	ErrGroupRequired = errors.New("kafka: consumer group must not be empty")
)

// Config 是 Kafka Client 的连接与认证配置（可用 contrib/config 直接加载，含 yaml/json tag）。
type Config struct {
	Brokers     []string      `yaml:"brokers" json:"brokers"`
	ClientID    string        `yaml:"client_id" json:"client_id"`
	SASL        *SASLConfig   `yaml:"sasl" json:"sasl"`
	TLS         *TLSConfig    `yaml:"tls" json:"tls"`
	DialTimeout time.Duration `yaml:"dial_timeout" json:"dial_timeout"` // 默认 10s
}

// SASLConfig 配置 SASL 认证。Mechanism 支持 PLAIN（默认）、SCRAM-SHA-256、SCRAM-SHA-512（大小写不敏感）。
type SASLConfig struct {
	Mechanism string `yaml:"mechanism" json:"mechanism"`
	Username  string `yaml:"username" json:"username"`
	Password  string `yaml:"password" json:"password"`
}

// TLSConfig 配置 TLS 加密连接。
type TLSConfig struct {
	Enabled            bool   `yaml:"enabled" json:"enabled"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify" json:"insecure_skip_verify"`
	CAFile             string `yaml:"ca_file" json:"ca_file"`
	ServerName         string `yaml:"server_name" json:"server_name"`
}

// ProducerConfig 是单个物理 topic 的生产者配置。零值字段取文档标注的默认值。
type ProducerConfig struct {
	// Topic 是物理 topic 名（必填）。
	Topic string `yaml:"topic" json:"topic"`
	// RequiredAcks 等待确认级别：-1（默认，全部 ISR）或 1（leader）。0 视为未设置取默认 -1，不允许配置 0 防止误配丢消息。
	RequiredAcks int `yaml:"required_acks" json:"required_acks"`
	// BatchSize 单批最大消息条数，默认 100。
	BatchSize int `yaml:"batch_size" json:"batch_size"`
	// BatchBytes 单批最大字节数，默认 0 取客户端默认 1MB。
	BatchBytes int64 `yaml:"batch_bytes" json:"batch_bytes"`
	// BatchTimeout 攒批最长等待时间，默认 10ms。
	BatchTimeout time.Duration `yaml:"batch_timeout" json:"batch_timeout"`
	// Compression 压缩算法：none（默认）/gzip/snappy/lz4/zstd。
	Compression string `yaml:"compression" json:"compression"`
	// MaxAttempts 单批投递尝试次数（含首次），默认 5。
	MaxAttempts int `yaml:"max_attempts" json:"max_attempts"`
	// WriteBackoffMin 写重试最小退避，默认 100ms。
	WriteBackoffMin time.Duration `yaml:"write_backoff_min" json:"write_backoff_min"`
	// WriteBackoffMax 写重试最大退避，默认 1s。
	WriteBackoffMax time.Duration `yaml:"write_backoff_max" json:"write_backoff_max"`
	// WriteTimeout 单次写入超时，默认 10s。
	WriteTimeout time.Duration `yaml:"write_timeout" json:"write_timeout"`
	// TopicReadyTimeout 遇到 UnknownTopicOrPartition（例如 topic 刚触发自动创建、元数据未传播完成）时的有界重试预算：
	// 默认 8s；负数表示不重试直接报错。kafka-go 的 WriteMessages 前置元数据查询遇 UnknownTopic 不走 MaxAttempts，
	// 因此由驱动在这一层做有界退避等待。
	TopicReadyTimeout time.Duration `yaml:"topic_ready_timeout" json:"topic_ready_timeout"`
	// AllowAutoTopicCreation 允许发送方请求 broker 自动创建 topic，默认 false（不做隐式建 topic 副作用）；
	// 开启后要求 broker 端开启 auto.create.topics.enable。
	AllowAutoTopicCreation *bool `yaml:"allow_auto_topic_creation" json:"allow_auto_topic_creation"`
}

// ConsumerConfig 是单个物理 topic + 消费组的消费者配置。
// 不包含 Concurrency / DrainTimeout / Handler / AckMode——它们属于核心订阅层。
type ConsumerConfig struct {
	// Topic 是物理 topic 名（必填）。
	Topic string `yaml:"topic" json:"topic"`
	// Group 是消费组名（必填，不允许为空：kafka-go 空 GroupID 会走非消费组模式只读分区 0 静默漏消息）。
	Group string `yaml:"group" json:"group"`
	// StartOffset 消费组无已提交位点时从哪里开始：earliest（默认）或 latest。
	StartOffset string `yaml:"start_offset" json:"start_offset"`
	// SessionTimeout 默认 15s（必须大于 HeartbeatInterval）。
	SessionTimeout time.Duration `yaml:"session_timeout" json:"session_timeout"`
	// RebalanceTimeout 默认 30s（必须 >= SessionTimeout）。
	RebalanceTimeout time.Duration `yaml:"rebalance_timeout" json:"rebalance_timeout"`
	// HeartbeatInterval 默认 3s。
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval" json:"heartbeat_interval"`
	// MinBytes 单次拉取最小字节数，默认 1。
	MinBytes int `yaml:"min_bytes" json:"min_bytes"`
	// MaxBytes 单次拉取最大字节数，默认 10MB。
	MaxBytes int `yaml:"max_bytes" json:"max_bytes"`
	// MaxWait 无数据时 broker 最长等待时间，默认 200ms。
	MaxWait time.Duration `yaml:"max_wait" json:"max_wait"`
	// CommitInterval 位点提交周期：0（默认）表示连续已确认前缀一推进就提交（合并并发唤醒）；
	// >0 表示按该周期攒批提交。无论哪种模式，底层 CommitMessages 都是同步等待 broker 应答的，失败会自动重试。
	CommitInterval time.Duration `yaml:"commit_interval" json:"commit_interval"`
	// CommitTimeout 单次提交 RPC 超时与关闭时最终冲刷（Flush）的预算上限，默认 5s（仍受外层等待预算约束）。
	CommitTimeout time.Duration `yaml:"commit_timeout" json:"commit_timeout"`
	// TopicReadyTimeout 启动消费前等待物理 topic 可见（至少一个分区）的有界预算，默认 30s；
	// 负数表示只探测一次不等待。预算耗尽仍不可见时 Receive 立即返回启动错误（不交给 kafka.Reader 空转卡死）。
	TopicReadyTimeout time.Duration `yaml:"topic_ready_timeout" json:"topic_ready_timeout"`
	// AllowAutoTopicCreation 消费侧在 topic 迟迟未出现时是否允许主动 CreateTopics（-1 取 broker 默认分区/副本参数），
	// 默认 false（消费者不隐式建 topic；需要请显式开启或预建 topic）。
	AllowAutoTopicCreation *bool `yaml:"allow_auto_topic_creation" json:"allow_auto_topic_creation"`
	// ReconnectMinBackoff 可恢复拉取失败的最小退避，默认 100ms。
	ReconnectMinBackoff time.Duration `yaml:"reconnect_min_backoff" json:"reconnect_min_backoff"`
	// ReconnectMaxBackoff 可恢复拉取失败的最大退避，默认 5s。
	ReconnectMaxBackoff time.Duration `yaml:"reconnect_max_backoff" json:"reconnect_max_backoff"`
}

func boolPtr(b bool) *bool { return &b }

func (c Config) normalized() (Config, error) {
	out := c
	if len(out.Brokers) == 0 {
		return Config{}, ErrNoBrokers
	}
	for i, b := range out.Brokers {
		if strings.TrimSpace(b) == "" {
			return Config{}, fmt.Errorf("kafka: brokers[%d] is empty", i)
		}
	}
	if out.DialTimeout < 0 {
		return Config{}, fmt.Errorf("kafka: dial_timeout must not be negative, got %s", out.DialTimeout)
	}
	if out.DialTimeout == 0 {
		out.DialTimeout = 10 * time.Second
	}
	if out.SASL != nil && out.SASL.Username == "" {
		return Config{}, errors.New("kafka: sasl.username is required when sasl is set")
	}
	if out.TLS != nil && out.TLS.Enabled {
		if _, err := buildTLSConfig(*out.TLS); err != nil {
			return Config{}, err
		}
	}
	return out, nil
}

func resolveProducer(cfg ProducerConfig) (ProducerConfig, error) {
	if cfg.Topic == "" {
		return ProducerConfig{}, ErrTopicRequired
	}
	p := cfg
	if p.RequiredAcks == 0 {
		p.RequiredAcks = -1
	}
	if p.RequiredAcks != -1 && p.RequiredAcks != 1 {
		return ProducerConfig{}, fmt.Errorf("kafka: producer.required_acks must be -1 (all ISR) or 1 (leader), got %d", p.RequiredAcks)
	}
	if p.BatchSize < 0 {
		return ProducerConfig{}, fmt.Errorf("kafka: producer.batch_size must not be negative, got %d", p.BatchSize)
	}
	if p.BatchSize == 0 {
		p.BatchSize = 100
	}
	if p.BatchBytes < 0 {
		return ProducerConfig{}, fmt.Errorf("kafka: producer.batch_bytes must not be negative, got %d", p.BatchBytes)
	}
	if p.BatchTimeout < 0 {
		return ProducerConfig{}, fmt.Errorf("kafka: producer.batch_timeout must not be negative, got %s", p.BatchTimeout)
	}
	if p.BatchTimeout == 0 {
		p.BatchTimeout = 10 * time.Millisecond
	}
	switch strings.ToLower(strings.TrimSpace(p.Compression)) {
	case "", "none":
		p.Compression = "none"
	case "gzip", "snappy", "lz4", "zstd":
		p.Compression = strings.ToLower(strings.TrimSpace(p.Compression))
	default:
		return ProducerConfig{}, fmt.Errorf("kafka: unsupported compression %q", p.Compression)
	}
	if p.MaxAttempts < 0 {
		return ProducerConfig{}, fmt.Errorf("kafka: producer.max_attempts must not be negative, got %d", p.MaxAttempts)
	}
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 5
	}
	if p.WriteBackoffMin < 0 {
		return ProducerConfig{}, errors.New("kafka: producer.write_backoff_min must not be negative")
	}
	if p.WriteBackoffMin == 0 {
		p.WriteBackoffMin = 100 * time.Millisecond
	}
	if p.WriteBackoffMax < 0 {
		return ProducerConfig{}, errors.New("kafka: producer.write_backoff_max must not be negative")
	}
	if p.WriteBackoffMax < p.WriteBackoffMin {
		p.WriteBackoffMax = max(1*time.Second, p.WriteBackoffMin)
	}
	if p.WriteTimeout < 0 {
		return ProducerConfig{}, errors.New("kafka: producer.write_timeout must not be negative")
	}
	if p.WriteTimeout == 0 {
		p.WriteTimeout = 10 * time.Second
	}
	if p.TopicReadyTimeout == 0 {
		p.TopicReadyTimeout = 8 * time.Second
	}
	if p.AllowAutoTopicCreation == nil {
		p.AllowAutoTopicCreation = boolPtr(false)
	}
	return p, nil
}

func resolveConsumer(cfg ConsumerConfig) (ConsumerConfig, error) {
	if cfg.Topic == "" {
		return ConsumerConfig{}, ErrTopicRequired
	}
	if cfg.Group == "" {
		// kafka-go 在 GroupID 为空时走非消费组模式只读单个分区，其余分区静默漏消息，必须装配期拒绝。
		return ConsumerConfig{}, fmt.Errorf("%w (topic %q)", ErrGroupRequired, cfg.Topic)
	}
	cu := cfg
	switch strings.ToLower(strings.TrimSpace(cu.StartOffset)) {
	case "", "earliest", "first":
		cu.StartOffset = "earliest"
	case "latest", "newest":
		cu.StartOffset = "latest"
	default:
		return ConsumerConfig{}, fmt.Errorf("kafka: consumer.start_offset must be earliest or latest, got %q", cu.StartOffset)
	}
	if cu.SessionTimeout < 0 || cu.RebalanceTimeout < 0 || cu.HeartbeatInterval < 0 {
		return ConsumerConfig{}, errors.New("kafka: session/rebalance/heartbeat timeout must not be negative")
	}
	if cu.SessionTimeout == 0 {
		cu.SessionTimeout = 15 * time.Second
	}
	if cu.HeartbeatInterval == 0 {
		cu.HeartbeatInterval = 3 * time.Second
	}
	if cu.RebalanceTimeout == 0 {
		cu.RebalanceTimeout = 30 * time.Second
	}
	if cu.HeartbeatInterval >= cu.SessionTimeout {
		return ConsumerConfig{}, fmt.Errorf("kafka: consumer.heartbeat_interval (%s) must be less than consumer.session_timeout (%s)", cu.HeartbeatInterval, cu.SessionTimeout)
	}
	if cu.RebalanceTimeout < cu.SessionTimeout {
		return ConsumerConfig{}, fmt.Errorf("kafka: consumer.rebalance_timeout (%s) must not be less than consumer.session_timeout (%s)", cu.RebalanceTimeout, cu.SessionTimeout)
	}
	if cu.MinBytes < 0 || cu.MaxBytes < 0 {
		return ConsumerConfig{}, errors.New("kafka: consumer min/max bytes must not be negative")
	}
	if cu.MinBytes == 0 {
		cu.MinBytes = 1
	}
	if cu.MaxBytes == 0 {
		cu.MaxBytes = 10 * 1024 * 1024
	}
	if cu.MinBytes > cu.MaxBytes {
		return ConsumerConfig{}, fmt.Errorf("kafka: consumer.min_bytes (%d) must not exceed consumer.max_bytes (%d)", cu.MinBytes, cu.MaxBytes)
	}
	if cu.MaxWait < 0 {
		return ConsumerConfig{}, errors.New("kafka: consumer.max_wait must not be negative")
	}
	if cu.MaxWait == 0 {
		cu.MaxWait = 200 * time.Millisecond
	}
	if cu.CommitInterval < 0 {
		return ConsumerConfig{}, fmt.Errorf("kafka: consumer.commit_interval must not be negative, got %s", cu.CommitInterval)
	}
	if cu.CommitTimeout < 0 {
		return ConsumerConfig{}, errors.New("kafka: consumer.commit_timeout must not be negative")
	}
	if cu.CommitTimeout == 0 {
		cu.CommitTimeout = 5 * time.Second
	}
	if cu.TopicReadyTimeout == 0 {
		cu.TopicReadyTimeout = 30 * time.Second
	}
	if cu.AllowAutoTopicCreation == nil {
		cu.AllowAutoTopicCreation = boolPtr(false)
	}
	if cu.ReconnectMinBackoff < 0 || cu.ReconnectMaxBackoff < 0 {
		return ConsumerConfig{}, errors.New("kafka: reconnect backoff must not be negative")
	}
	if cu.ReconnectMinBackoff == 0 {
		cu.ReconnectMinBackoff = 100 * time.Millisecond
	}
	if cu.ReconnectMaxBackoff == 0 {
		cu.ReconnectMaxBackoff = 5 * time.Second
	}
	if cu.ReconnectMaxBackoff < cu.ReconnectMinBackoff {
		cu.ReconnectMaxBackoff = cu.ReconnectMinBackoff
	}
	return cu, nil
}

func buildTLSConfig(c TLSConfig) (*tls.Config, error) {
	cfg := &tls.Config{
		InsecureSkipVerify: c.InsecureSkipVerify, //nolint:gosec // 由调用方显式配置开启
		ServerName:         c.ServerName,
		MinVersion:         tls.VersionTLS12,
	}
	if c.CAFile != "" {
		pem, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, fmt.Errorf("kafka: read tls.ca_file %q: %w", c.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("kafka: tls.ca_file %q contains no valid PEM certificate", c.CAFile)
		}
		cfg.RootCAs = pool
	}
	return cfg, nil
}

func buildSASLMechanism(c *SASLConfig) (sasl.Mechanism, error) {
	if c == nil {
		return nil, nil
	}
	switch strings.ToUpper(strings.TrimSpace(c.Mechanism)) {
	case "", "PLAIN":
		return plain.Mechanism{Username: c.Username, Password: c.Password}, nil
	case "SCRAM-SHA-256":
		return scram.Mechanism(scram.SHA256, c.Username, c.Password)
	case "SCRAM-SHA-512":
		return scram.Mechanism(scram.SHA512, c.Username, c.Password)
	default:
		return nil, fmt.Errorf("kafka: unsupported sasl.mechanism %q (want PLAIN/SCRAM-SHA-256/SCRAM-SHA-512)", c.Mechanism)
	}
}

func compressionOf(name string) segkafka.Compression {
	switch name {
	case "gzip":
		return segkafka.Gzip
	case "snappy":
		return segkafka.Snappy
	case "lz4":
		return segkafka.Lz4
	case "zstd":
		return segkafka.Zstd
	default:
		return segkafka.Compression(0)
	}
}

func startOffsetOf(s string) int64 {
	if s == "latest" {
		return segkafka.LastOffset
	}
	return segkafka.FirstOffset
}
