// Package orderapp 是订单上下文的应用层：用例编排领域对象与仓储端口。
//
// 应用层只依赖领域层，不认识 HTTP、Kafka、SQL，也不依赖任何框架（包括 orbit）：入站适配器
// （interfaces/*）调用它，仓储端口由基础设施层实现。依赖注入发生在组合根（模块根目录的
// app.go）：构造函数登记进 start.Provide，参数由容器注入，这里的构造函数就是普通函数。
package orderapp

import (
	"context"
	"fmt"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/domain/order"
)

// Service 是订单用例的入口。HTTP handler 与消息消费端只依赖它，不直接碰仓储。
type Service struct {
	repo order.Repository
}

// NewService 用给定仓储创建订单应用服务。
func NewService(repo order.Repository) *Service {
	return &Service{repo: repo}
}

// CreateOrder 下单。不变量由领域保证；订单与它的领域事件在同一事务里落库，
// 事件由 outbox relay 异步发布——调用方不阻塞在消息系统上。
func (s *Service) CreateOrder(ctx context.Context, amount int64) (*order.Order, error) {
	o, err := order.New(amount)
	if err != nil {
		return nil, err
	}
	stored, err := s.repo.Add(ctx, o)
	if err != nil {
		return nil, fmt.Errorf("orderapp: create order: %w", err)
	}
	return stored, nil
}

// GetOrder 按 ID 查询订单；不存在时返回包装了 order.ErrNotFound 的错误。
func (s *Service) GetOrder(ctx context.Context, id string) (*order.Order, error) {
	o, err := s.repo.Find(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("orderapp: get order %q: %w", id, err)
	}
	return o, nil
}

// ConfirmOrder 确认订单：消费端对 order.created 事件的处理。重复调用无害。
func (s *Service) ConfirmOrder(ctx context.Context, id string) error {
	o, err := s.repo.Find(ctx, id)
	if err != nil {
		return fmt.Errorf("orderapp: confirm order %q: %w", id, err)
	}
	o.Confirm()
	if _, err := s.repo.Save(ctx, o); err != nil {
		return fmt.Errorf("orderapp: confirm order %q: %w", id, err)
	}
	return nil
}
