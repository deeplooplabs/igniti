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

// Config 是 Kafka Driver 的强类型配置（可用 contrib/config 直接加载，yaml/json tag 对应）。
// 单个 Driver 绑定一组 Kafka 集群（Brokers）；接入多个独立集群请创建多个 Driver 实例。
type Config struct {
	Brokers  []string       `yaml:"brokers" json:"brokers"`
	ClientID string         `yaml:"client_id" json:"client_id"`
	SASL     *SASLConfig    `yaml:"sasl" json:"sasl"`
	TLS      *TLSConfig     `yaml:"tls" json:"tls"`
	Producer ProducerConfig `yaml:"producer" json:"producer"`
	Consumer ConsumerConfig `yaml:"consumer" json:"consumer"`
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

// ProducerConfig 发布端参数。
type ProducerConfig struct {
	RequiredAcks           int           `yaml:"required_acks" json:"required_acks"`                         // 默认 -1（全部 ISR）；1 仅 leader；0 视为未设置取默认 -1
	BatchSize              int           `yaml:"batch_size" json:"batch_size"`                               // 默认 100
	BatchBytes             int64         `yaml:"batch_bytes" json:"batch_bytes"`                             // 默认 0（客户端默认 1MB）
	BatchTimeout           time.Duration `yaml:"batch_timeout" json:"batch_timeout"`                         // 默认 10ms（低延迟微批）
	Compression            string        `yaml:"compression" json:"compression"`                             // none/gzip/snappy/lz4/zstd，默认 none
	MaxAttempts            int           `yaml:"max_attempts" json:"max_attempts"`                           // 默认 5 次发送尝试（含首次）
	WriteBackoffMin        time.Duration `yaml:"write_backoff_min" json:"write_backoff_min"`                 // 写重试最小退避，默认 100ms（覆盖 topic 自动创建元数据传播窗口）
	WriteBackoffMax        time.Duration `yaml:"write_backoff_max" json:"write_backoff_max"`                 // 写重试最大退避，默认 1s
	TopicReadyTimeout      time.Duration `yaml:"topic_ready_timeout" json:"topic_ready_timeout"`             // 遇到 topic 元数据未就绪（自动创建中）的有界等待预算，默认 8s；负数 = 不重试
	AllowAutoTopicCreation *bool         `yaml:"allow_auto_topic_creation" json:"allow_auto_topic_creation"` // 允许 producer 元数据请求触发 broker 自动建 topic，默认 true（指针区分未设置与显式 false）
	WriteTimeout           time.Duration `yaml:"write_timeout" json:"write_timeout"`                         // 默认 10s
}

// ConsumerConfig 消费端参数。
type ConsumerConfig struct {
	StartOffset         string        `yaml:"start_offset" json:"start_offset"`                   // earliest（默认，新消费组从头读不丢启动窗口消息）或 latest
	SessionTimeout      time.Duration `yaml:"session_timeout" json:"session_timeout"`             // 默认 15s
	RebalanceTimeout    time.Duration `yaml:"rebalance_timeout" json:"rebalance_timeout"`         // 默认 30s
	HeartbeatInterval   time.Duration `yaml:"heartbeat_interval" json:"heartbeat_interval"`       // 默认 3s
	MinBytes            int           `yaml:"min_bytes" json:"min_bytes"`                         // 默认 1
	MaxBytes            int           `yaml:"max_bytes" json:"max_bytes"`                         // 默认 10MB
	MaxWait             time.Duration `yaml:"max_wait" json:"max_wait"`                           // 默认 200ms
	CommitTimeout       time.Duration `yaml:"commit_timeout" json:"commit_timeout"`               // 单次同步提交位移超时，默认 3s
	ReconnectMinBackoff time.Duration `yaml:"reconnect_min_backoff" json:"reconnect_min_backoff"` // 底层拉取断线重试初始退避，默认 100ms
	ReconnectMaxBackoff time.Duration `yaml:"reconnect_max_backoff" json:"reconnect_max_backoff"` // 重试最大退避，默认 5s
	// TopicReadyTimeout 消费前等待物理 topic 就绪的独立预算（默认 30s；负数 = 不等待，探测一次不满足即报错）。
	// 绝不无限等待：预算耗尽时 Consume 返回错误，Subscribe 同步失败。
	TopicReadyTimeout time.Duration `yaml:"topic_ready_timeout" json:"topic_ready_timeout"`
	// MaxConsecutiveFailures 连续拉取失败 / 连续提交失败的上限（两者独立计数，默认 10；负数 = 不限）。
	// 超过上限返回错误让应用关停，绝不无限静默重试。
	MaxConsecutiveFailures int `yaml:"max_consecutive_failures" json:"max_consecutive_failures"`
	// AllowAutoTopicCreation 消费侧是否允许主动 CreateTopics（默认跟随 producer.allow_auto_topic_creation）。
	// 生产环境建议显式设为 false 并由运维预先建好 topic（消费者建 topic 需要额外权限，属于隐式副作用）。
	AllowAutoTopicCreation *bool `yaml:"allow_auto_topic_creation" json:"allow_auto_topic_creation"`
}

// defaults 返回补齐默认值与校验后的配置副本（不修改调用方传入的原值）。
func (c Config) normalized() (Config, error) {
	out := c
	if len(out.Brokers) == 0 {
		return Config{}, errors.New("kafka: brokers must not be empty")
	}
	for i, b := range out.Brokers {
		if strings.TrimSpace(b) == "" {
			return Config{}, fmt.Errorf("kafka: brokers[%d] is empty", i)
		}
	}

	p := out.Producer
	// RequiredAcks：0 显式代表 RequireNone；未配置场景 Go 零值也是 0，如何区分"默认 -1"与"显式 0"？
	// 规则：RequiredAcks 只允许 1 或 -1（0 视为未设置取默认 -1；确实需要 fire-and-forget 的用户可通过显式 -2 内部值？
	// 更好：用明确语义避免 0 歧义 —— 0 = 未设置取默认 -1（全部副本确认），不允许配置 0（防止误配丢消息））。
	if p.RequiredAcks == 0 {
		p.RequiredAcks = -1
	}
	if p.RequiredAcks != -1 && p.RequiredAcks != 1 {
		return Config{}, fmt.Errorf("kafka: producer.required_acks must be -1 (all ISR) or 1 (leader), got %d", p.RequiredAcks)
	}
	if p.BatchSize <= 0 {
		p.BatchSize = 100
	}
	if p.BatchTimeout <= 0 {
		p.BatchTimeout = 10 * time.Millisecond
	}
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 5
	}
	if p.WriteBackoffMin <= 0 {
		p.WriteBackoffMin = 100 * time.Millisecond
	}
	if p.WriteBackoffMax < p.WriteBackoffMin {
		p.WriteBackoffMax = 1 * time.Second
		if p.WriteBackoffMax < p.WriteBackoffMin {
			p.WriteBackoffMax = p.WriteBackoffMin
		}
	}
	if p.TopicReadyTimeout == 0 {
		p.TopicReadyTimeout = 8 * time.Second
	}
	if p.AllowAutoTopicCreation == nil {
		t := true
		p.AllowAutoTopicCreation = &t
	}
	if p.WriteTimeout <= 0 {
		p.WriteTimeout = 10 * time.Second
	}
	switch strings.ToLower(strings.TrimSpace(p.Compression)) {
	case "", "none":
		p.Compression = "none"
	case "gzip", "snappy", "lz4", "zstd":
		p.Compression = strings.ToLower(strings.TrimSpace(p.Compression))
	default:
		return Config{}, fmt.Errorf("kafka: unsupported compression %q (want none/gzip/snappy/lz4/zstd)", p.Compression)
	}
	out.Producer = p

	cu := out.Consumer
	switch strings.ToLower(strings.TrimSpace(cu.StartOffset)) {
	case "", "earliest", "first":
		cu.StartOffset = "earliest"
	case "latest", "newest":
		cu.StartOffset = "latest"
	default:
		return Config{}, fmt.Errorf("kafka: consumer.start_offset must be earliest or latest, got %q", cu.StartOffset)
	}
	if cu.SessionTimeout <= 0 {
		cu.SessionTimeout = 15 * time.Second
	}
	if cu.RebalanceTimeout <= 0 {
		cu.RebalanceTimeout = 30 * time.Second
	}
	if cu.HeartbeatInterval <= 0 {
		cu.HeartbeatInterval = 3 * time.Second
	}
	if cu.MinBytes <= 0 {
		cu.MinBytes = 1
	}
	if cu.MaxBytes <= 0 {
		cu.MaxBytes = 10 * 1024 * 1024
	}
	if cu.MaxWait <= 0 {
		cu.MaxWait = 200 * time.Millisecond
	}
	if cu.CommitTimeout <= 0 {
		cu.CommitTimeout = 3 * time.Second
	}
	if cu.ReconnectMinBackoff <= 0 {
		cu.ReconnectMinBackoff = 100 * time.Millisecond
	}
	if cu.ReconnectMaxBackoff < cu.ReconnectMinBackoff {
		cu.ReconnectMaxBackoff = cu.ReconnectMinBackoff
	}
	if cu.TopicReadyTimeout == 0 {
		cu.TopicReadyTimeout = 30 * time.Second
	}
	if cu.MaxConsecutiveFailures == 0 {
		cu.MaxConsecutiveFailures = 10
	}
	if cu.AllowAutoTopicCreation == nil {
		cu.AllowAutoTopicCreation = out.Producer.AllowAutoTopicCreation
	}
	// kafka-go 的 NewReader 对非法配置直接 panic：必须在构造期拦下，绝不留到运行期崩进程。
	if cu.MinBytes > cu.MaxBytes {
		return Config{}, fmt.Errorf("kafka: consumer.min_bytes (%d) must not exceed consumer.max_bytes (%d)", cu.MinBytes, cu.MaxBytes)
	}
	if cu.HeartbeatInterval >= cu.SessionTimeout {
		return Config{}, fmt.Errorf("kafka: consumer.heartbeat_interval (%s) must be less than consumer.session_timeout (%s)", cu.HeartbeatInterval, cu.SessionTimeout)
	}
	if cu.RebalanceTimeout < cu.SessionTimeout {
		return Config{}, fmt.Errorf("kafka: consumer.rebalance_timeout (%s) must not be less than consumer.session_timeout (%s)", cu.RebalanceTimeout, cu.SessionTimeout)
	}
	out.Consumer = cu

	if out.SASL != nil {
		if out.SASL.Username == "" {
			return Config{}, errors.New("kafka: sasl.username is required when sasl is set")
		}
	}
	if out.TLS != nil && out.TLS.Enabled {
		if _, err := buildTLSConfig(*out.TLS); err != nil {
			return Config{}, err // CA 文件缺失或格式错误在构造期同步报错，绝不拖到运行期
		}
	}
	return out, nil
}

func buildTLSConfig(c TLSConfig) (*tls.Config, error) {
	cfg := &tls.Config{
		InsecureSkipVerify: c.InsecureSkipVerify, //nolint:gosec // 由用户显式配置开启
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
		m, err := scram.Mechanism(scram.SHA256, c.Username, c.Password)
		if err != nil {
			return nil, fmt.Errorf("kafka: build SCRAM-SHA-256 mechanism: %w", err)
		}
		return m, nil
	case "SCRAM-SHA-512":
		m, err := scram.Mechanism(scram.SHA512, c.Username, c.Password)
		if err != nil {
			return nil, fmt.Errorf("kafka: build SCRAM-SHA-512 mechanism: %w", err)
		}
		return m, nil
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
		return segkafka.Compression(0) // 0 = 不压缩
	}
}

func startOffsetOf(s string) int64 {
	if s == "latest" {
		return segkafka.LastOffset
	}
	return segkafka.FirstOffset
}
