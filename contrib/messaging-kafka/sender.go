package kafka

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/deeplooplabs/igniti/contrib/messaging"
	segkafka "github.com/segmentio/kafka-go"
)

// Sender 是基于 kafka-go Writer 的单物理 topic 发送句柄，实现 messaging.Sender。
// 默认同步发送（WriteMessages 按配置的 RequiredAcks 等待 broker 确认）；共享 Broker 的 Transport。
type Sender struct {
	broker *Broker
	cfg    ProducerConfig
	writer writerAPI

	closed    atomic.Bool
	closeOnce sync.Once
	closeDone chan struct{}
	closeErr  error
}

var _ messaging.Sender = (*Sender)(nil)

// NewSender 创建一个绑定到 cfg.Topic 物理 topic 的发送句柄。构造时不连接 broker，参数非法立即报错。
func (b *Broker) NewSender(cfg ProducerConfig) (*Sender, error) {
	pcfg, err := resolveProducer(cfg)
	if err != nil {
		return nil, err
	}
	s := &Sender{
		broker:    b,
		cfg:       pcfg,
		closeDone: make(chan struct{}),
	}
	if err := b.registerSender(s); err != nil {
		return nil, err
	}
	w := b.openWriter(pcfg, b.transport)
	if w == nil {
		b.removeSender(s)
		return nil, errors.New("kafka: open writer returned nil")
	}
	s.writer = w
	return s, nil
}

// Send 把消息批量写入 Sender 绑定的物理 topic。返回 nil 表示已按 RequiredAcks 被 broker 确认。
// 只透传调用方给出的 Headers，不自动注入 ID 等额外 header；Key 为空字符串时传 nil（让 balancer 随机分区）。
// 部分消息写入失败（kafka.WriteErrors）时返回包装后的 *messaging.SendError（Errs 与传入批次一一对应）。
func (s *Sender) Send(ctx context.Context, msgs ...*messaging.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	if ctx == nil {
		return errors.New("kafka: nil context")
	}
	if s.closed.Load() || s.broker.isClosed() {
		return messaging.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	kmsgs := make([]segkafka.Message, len(msgs))
	for i, m := range msgs {
		if m == nil {
			return fmt.Errorf("kafka: send to topic %q: message must not be nil", s.cfg.Topic)
		}
		headers := make([]segkafka.Header, 0, len(m.Headers))
		keys := make([]string, 0, len(m.Headers))
		for k := range m.Headers {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			headers = append(headers, segkafka.Header{Key: k, Value: []byte(m.Headers[k])})
		}
		var key []byte
		if m.Key != "" {
			key = append([]byte(nil), []byte(m.Key)...)
		}
		kmsgs[i] = segkafka.Message{
			Topic:   s.cfg.Topic,
			Key:     key,
			Value:   append([]byte(nil), m.Payload...),
			Headers: headers,
		}
	}

	// topic 刚自动创建时元数据传播未完成，WriteMessages 的前置 partitions 查询会遇 UnknownTopic 直接失败
	// （不走 MaxAttempts）；这里对 UnknownTopicOrPartition 做有界退避等待。
	readyDeadline := time.Time{}
	if s.cfg.TopicReadyTimeout > 0 {
		readyDeadline = time.Now().Add(s.cfg.TopicReadyTimeout)
	}
	waitDelay := 50 * time.Millisecond
	for {
		err := s.writer.WriteMessages(ctx, kmsgs...)
		if err == nil {
			return nil
		}
		if !isUnknownTopicErr(err) || s.cfg.TopicReadyTimeout < 0 || time.Now().After(readyDeadline) {
			return fmt.Errorf("kafka: write %d message(s) to topic %q: %w", len(kmsgs), s.cfg.Topic, wrapSendError(err))
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !sleepCtx(ctx, waitDelay) {
			return ctx.Err()
		}
		waitDelay *= 2
		if waitDelay > 300*time.Millisecond {
			waitDelay = 300 * time.Millisecond
		}
	}
}

// Close 刷新并关闭 Writer。共享的 Transport 由 Broker.Close 统一释放，这里不越权关闭。
// 尊重 ctx 预算；幂等且并发安全：首个调用者拿到 writer.Close 错误，后到者等完成后返回 nil
// （关闭错误只报告一次，与 readSession.close 的语义一致）。
func (s *Sender) Close(ctx context.Context) error {
	if ctx == nil {
		return errors.New("kafka: nil context")
	}
	leader := false
	s.closeOnce.Do(func() {
		leader = true
		s.closed.Store(true)
		s.broker.removeSender(s)
		go func() {
			s.closeErr = s.closeWriter()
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

// closeWriter 关闭 Writer 并兜底 panic：panic 不打崩进程，而是转成带堆栈的关闭错误交还首个调用者。
func (s *Sender) closeWriter() (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("kafka: close writer for topic %q panicked: %v\n%s", s.cfg.Topic, p, debug.Stack())
		}
	}()
	return s.writer.Close()
}

// wrapSendError 把 kafka.WriteErrors 映射为标准的 messaging.SendError，同时保留原始错误在错误链中。
func wrapSendError(err error) error {
	var writeErrs segkafka.WriteErrors
	if !errors.As(err, &writeErrs) {
		return err
	}
	errs := make([]error, len(writeErrs))
	copy(errs, writeErrs)
	return fmt.Errorf("%w: %w", &messaging.SendError{Errs: errs}, err)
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
	return false
}
