package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
)

// OrderRepository 用 PostgreSQL 实现 order.Repository。
type OrderRepository struct {
	db *DB
}

var _ order.Repository = (*OrderRepository)(nil)

// NewOrderRepository 创建订单仓储。
func NewOrderRepository(db *DB) *OrderRepository {
	return &OrderRepository{db: db}
}

// Add 写入订单，并在同一个事务里把它记录的领域事件写进 outbox。
func (r *OrderRepository) Add(ctx context.Context, o *order.Order) (*order.Order, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("postgres: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // Commit 之后是 no-op

	var createdAt time.Time
	if err := tx.QueryRowContext(ctx,
		`INSERT INTO orders (id, amount) VALUES ($1, $2) RETURNING created_at`,
		o.ID(), o.Amount(),
	).Scan(&createdAt); err != nil {
		return nil, fmt.Errorf("postgres: insert order %q: %w", o.ID(), err)
	}
	if err := appendOutbox(ctx, tx, o); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("postgres: commit: %w", err)
	}
	return order.Reconstitute(o.ID(), o.Amount(), o.Status(), createdAt), nil
}

// Find 按 ID 读取订单；不存在时返回包装了 order.ErrNotFound 的错误。
func (r *OrderRepository) Find(ctx context.Context, id string) (*order.Order, error) {
	var (
		amount    int64
		status    order.Status
		createdAt time.Time
	)
	err := r.db.QueryRowContext(ctx,
		`SELECT amount, status, created_at FROM orders WHERE id = $1`, id,
	).Scan(&amount, &status, &createdAt)
	if err != nil {
		return nil, selectError(id, err)
	}
	return order.Reconstitute(id, amount, status, createdAt), nil
}

// Save 持久化订单的状态变更，并在同一个事务里写入它新记录的领域事件。
func (r *OrderRepository) Save(ctx context.Context, o *order.Order) (*order.Order, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("postgres: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // Commit 之后是 no-op

	var (
		amount    int64
		createdAt time.Time
	)
	err = tx.QueryRowContext(ctx,
		`UPDATE orders SET status = $1 WHERE id = $2 RETURNING amount, created_at`,
		o.Status(), o.ID(),
	).Scan(&amount, &createdAt)
	if err != nil {
		return nil, selectError(o.ID(), err)
	}
	if err := appendOutbox(ctx, tx, o); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("postgres: commit: %w", err)
	}
	return order.Reconstitute(o.ID(), amount, o.Status(), createdAt), nil
}

// selectError 把“没有这一行”翻译成领域错误 order.ErrNotFound，其余错误原样包装。
func selectError(id string, err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("postgres: select order %q: %w", id, order.ErrNotFound)
	}
	return fmt.Errorf("postgres: select order %q: %w", id, err)
}

// appendOutbox 把聚合尚未持久化的领域事件写进 outbox：事件名即逻辑 topic 名，聚合 ID 即消息键
// （同一聚合的事件落到同一分区，消费端才能按 key 保序）。事务的提交与回滚由调用方负责。
func appendOutbox(ctx context.Context, tx *sql.Tx, o *order.Order) error {
	for _, ev := range o.PullEvents() {
		payload, err := json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("postgres: marshal %s: %w", ev.EventName(), err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO outbox (aggregate_id, topic, key, payload) VALUES ($1, $2, $3, $4)`,
			o.ID(), ev.EventName(), o.ID(), string(payload), // 以文本写入 JSONB 列
		); err != nil {
			return fmt.Errorf("postgres: insert outbox %s: %w", ev.EventName(), err)
		}
	}
	return nil
}
