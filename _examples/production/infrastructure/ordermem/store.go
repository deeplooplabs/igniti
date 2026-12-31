// Package ordermem 是订单仓储与 outbox 存储端口的内存实现。
//
// 它是这两个端口的第二个实现，用来验证依赖方向：应用层与入站适配器只依赖端口，
// 换成内存实现就能在不启动 PostgreSQL 的情况下测试。生产装配用的是 infrastructure/postgres。
package ordermem

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
)

// Store 在内存里保存订单与待发布的 outbox 事件，同时实现 order.Repository 与 outbox.Store。
type Store struct {
	mu      sync.Mutex
	orders  map[string]*order.Order
	pending []outbox.Event // 待发布的事件，按写入顺序
}

var (
	_ order.Repository = (*Store)(nil)
	_ outbox.Store     = (*Store)(nil)
)

// New 创建一个空的内存存储。
func New() *Store {
	return &Store{orders: make(map[string]*order.Order)}
}

// Add 保存一张新订单，并把它的领域事件放进待发布队列（与 PostgreSQL 实现一样，
// 订单与事件一起生效）。ID 重复时返回错误。
func (s *Store) Add(ctx context.Context, o *order.Order) (*order.Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.orders[o.ID()]; dup {
		return nil, fmt.Errorf("ordermem: add order %q: already exists", o.ID())
	}
	events, err := pendingEvents(o)
	if err != nil {
		return nil, err
	}
	// 与 PostgreSQL 实现一样：created_at 由存储在落库时赋值。
	createdAt := o.CreatedAt()
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	stored := order.Reconstitute(o.ID(), o.Amount(), o.Status(), createdAt)
	s.orders[stored.ID()] = stored
	s.pending = append(s.pending, events...)
	return copyOf(stored), nil
}

// Find 按 ID 读取订单；不存在时返回包装了 order.ErrNotFound 的错误。
func (s *Store) Find(ctx context.Context, id string) (*order.Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.orders[id]
	if !ok {
		return nil, fmt.Errorf("ordermem: find order %q: %w", id, order.ErrNotFound)
	}
	return copyOf(o), nil
}

// Save 保存订单的状态变更，并把它新记录的领域事件放进待发布队列。
func (s *Store) Save(ctx context.Context, o *order.Order) (*order.Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.orders[o.ID()]
	if !ok {
		return nil, fmt.Errorf("ordermem: save order %q: %w", o.ID(), order.ErrNotFound)
	}
	events, err := pendingEvents(o)
	if err != nil {
		return nil, err
	}
	stored := order.Reconstitute(o.ID(), current.Amount(), o.Status(), current.CreatedAt())
	s.orders[stored.ID()] = stored
	s.pending = append(s.pending, events...)
	return copyOf(stored), nil
}

// Dispatch 把最早的一批待发布事件交给 publish；全部成功才把这批移出队列，
// 任一失败则整批留在队列里（与 PostgreSQL 实现的语义一致）。
func (s *Store) Dispatch(ctx context.Context, publish func(context.Context, outbox.Event) error, limit int) (int, error) {
	if limit <= 0 {
		return 0, errors.New("ordermem: dispatch limit must be greater than zero")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	batch := s.pending
	if len(batch) > limit {
		batch = batch[:limit]
	}
	for _, ev := range batch {
		if err := publish(ctx, ev); err != nil {
			return 0, fmt.Errorf("ordermem: publish outbox %s key %s: %w", ev.Topic, ev.Key, err)
		}
	}
	s.pending = s.pending[len(batch):]
	return len(batch), nil
}

// pendingEvents 把聚合尚未持久化的领域事件翻译成 outbox 事件，规则与 PostgreSQL 实现相同：
// 事件名即逻辑 topic 名，聚合 ID 即消息键，消息体是事件的 JSON。
func pendingEvents(o *order.Order) ([]outbox.Event, error) {
	var events []outbox.Event
	for _, ev := range o.PullEvents() {
		payload, err := json.Marshal(ev)
		if err != nil {
			return nil, fmt.Errorf("ordermem: marshal %s: %w", ev.EventName(), err)
		}
		events = append(events, outbox.Event{Topic: ev.EventName(), Key: o.ID(), Payload: payload})
	}
	return events, nil
}

// copyOf 返回聚合的独立副本：存储与调用方各持一份，谁也改不到谁。
func copyOf(o *order.Order) *order.Order {
	return order.Reconstitute(o.ID(), o.Amount(), o.Status(), o.CreatedAt())
}
