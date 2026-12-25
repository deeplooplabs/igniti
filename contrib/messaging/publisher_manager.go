package messaging

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"
)

// PublisherManager 管理一组按逻辑 topic 注册的 Publisher。
//
// 注册表在构造后不可变。Manager 拥有传入 Sender 句柄的生命周期（拥有权随调用转移，包括构造失败时的清理）：
//   - 成功：由 Close(ctx) 统一关闭全部 Sender（可把 Manager 传给 ignite.WithClosers，Close(ctx) 签名天然满足）；
//     底层共享连接（如 kafka.Client）不归 Manager 关闭，由用户在组装层自行关闭；
//   - 失败：Manager 立即在有界预算内关闭全部非 nil Sender 并把关闭错误并入返回错误，调用方失败后再也不要关它们。
//
// PublisherManager 没有后台 goroutine、没有 Run/Start，不是 ignite.Unit。
type PublisherManager struct {
	publishers map[string]*Publisher
	topics     []Topic // 已按 logical/physical 排序，关闭与遍历顺序稳定
	senders    []Sender

	closeOnce sync.Once
	closeDone chan struct{}
	closeErr  error
}

type publisherEntry struct {
	topic  Topic
	sender Sender
}

// NewPublisherManager 基于 map[Topic]Sender 创建生产端管理器（允许空 map）。
func NewPublisherManager(senders map[Topic]Sender, opts ...PublisherManagerOption) (*PublisherManager, error) {
	options := newPublisherOptions(opts)

	entries := make([]publisherEntry, 0, len(senders))
	for topic, sender := range senders {
		entries = append(entries, publisherEntry{topic: topic, sender: sender})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].topic.logical != entries[j].topic.logical {
			return entries[i].topic.logical < entries[j].topic.logical
		}
		return entries[i].topic.physical < entries[j].topic.physical
	})

	var errs []error
	seen := make(map[string]Topic, len(entries))
	seenHandles := make(map[uintptr]Topic, len(entries))
	for _, e := range entries {
		if err := validateTopic(e.topic); err != nil {
			errs = append(errs, err)
			continue
		}
		if prev, ok := seen[e.topic.logical]; ok {
			errs = append(errs, fmt.Errorf("%w: %q registered for both %s and %s",
				ErrDuplicateTopic, e.topic.logical, prev, e.topic))
			continue
		}
		seen[e.topic.logical] = e.topic
		if isTypedNil(e.sender) {
			errs = append(errs, fmt.Errorf("%w: topic %s", ErrNilSender, e.topic))
			continue
		}
		if id := instanceID(e.sender); id != 0 {
			if prev, dup := seenHandles[id]; dup {
				errs = append(errs, fmt.Errorf("%w: sender instance used for both %s and %s", ErrDuplicateHandle, prev, e.topic))
			} else {
				seenHandles[id] = e.topic
			}
		}
	}

	// Topic 级配置只能挂在已注册的逻辑 topic 上；按键排序保证报错顺序稳定。
	for _, keys := range [][]string{
		slices.Sorted(maps.Keys(options.topicMarshalers)),
		slices.Sorted(maps.Keys(options.topicPublishMws)),
	} {
		for _, logical := range keys {
			if _, ok := seen[logical]; !ok {
				errs = append(errs, fmt.Errorf("%w: topic option references unregistered topic %q", ErrUnknownTopic, logical))
			}
		}
	}
	if len(errs) > 0 {
		cctx, cancel := context.WithTimeout(context.Background(), defaultConstructorCleanupTimeout)
		defer cancel()
		errs = append(errs, closeSenderEntries(cctx, entries))
		return nil, joinErrors(errs)
	}

	m := &PublisherManager{
		publishers: make(map[string]*Publisher, len(entries)),
		topics:     make([]Topic, 0, len(entries)),
		senders:    make([]Sender, 0, len(entries)),
		closeDone:  make(chan struct{}),
	}
	for _, e := range entries {
		marshaler := options.marshaler
		if tm, ok := options.topicMarshalers[e.topic.logical]; ok {
			marshaler = tm
		}
		m.publishers[e.topic.logical] = &Publisher{
			topic:           e.topic,
			sender:          e.sender,
			publishMws:      slices.Concat(options.publishMws, options.topicPublishMws[e.topic.logical]),
			marshaler:       marshaler,
			newID:           options.newID,
			logger:          options.logger,
			standardHeaders: options.standardHeaders,
		}
		m.topics = append(m.topics, e.topic)
		m.senders = append(m.senders, e.sender)
	}
	return m, nil
}

// Publisher 按逻辑 topic 查找 Publisher；未注册返回 (nil, false)。
func (m *PublisherManager) Publisher(logical string) (*Publisher, bool) {
	p, ok := m.publishers[logical]
	return p, ok
}

// Topics 返回全部注册的 Topic 副本，按 logical / physical 排序。
func (m *PublisherManager) Topics() []Topic {
	return slices.Clone(m.topics)
}

// Close 关闭全部 Sender 并把 Publisher 置为已关闭；之后 Publish 返回 ErrPublisherClosed。
// 尊重调用方 ctx 预算（到期返回 ctx.Err()，后台关闭仍按原预算继续完成）。幂等且并发安全。
func (m *PublisherManager) Close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("messaging: nil context")
	}
	m.closeOnce.Do(func() {
		for _, p := range m.publishers {
			p.closed.Store(true)
		}
		go func() {
			var errs []error
			for i, sender := range m.senders {
				if err := safeCloseSender(ctx, sender); err != nil {
					errs = append(errs, fmt.Errorf("messaging: close sender for %s: %w", m.topics[i], err))
				}
			}
			m.closeErr = joinErrors(errs)
			close(m.closeDone)
		}()
	})
	select {
	case <-m.closeDone:
		return m.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func safeCloseSender(ctx context.Context, s Sender) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = panicToError("close sender", r)
		}
	}()
	return s.Close(ctx)
}

func closeSenderEntries(ctx context.Context, entries []publisherEntry) error {
	var errs []error
	seen := make(map[uintptr]struct{}, len(entries))
	for _, e := range entries {
		if isTypedNil(e.sender) {
			continue
		}
		if id := instanceID(e.sender); id != 0 {
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
		}
		if err := safeCloseSender(ctx, e.sender); err != nil {
			errs = append(errs, fmt.Errorf("messaging: close sender for %s after construction failure: %w", e.topic, err))
		}
	}
	return joinErrors(errs)
}
