package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
)

// Outbox 用 PostgreSQL 实现 outbox.Store。
type Outbox struct {
	db *DB
}

var _ outbox.Store = (*Outbox)(nil)

// NewOutbox 创建 outbox 存储。
func NewOutbox(db *DB) *Outbox {
	return &Outbox{db: db}
}

// Dispatch 取一批未发布事件（FOR UPDATE SKIP LOCKED：多实例同时投递互不阻塞、互不重复），
// 在持有行锁的事务内逐条发布，全部成功后标记已发布并提交。
//
// 任一发布失败则回滚整批（行锁随事务释放），留待下个 tick 重试。如果发布成功之后、提交之前
// 进程崩溃，这批事件会被再次发布——所以投递语义是 at-least-once，消费端必须幂等。
func (o *Outbox) Dispatch(ctx context.Context, publish func(context.Context, outbox.Event) error, limit int) (int, error) {
	if limit <= 0 {
		return 0, errors.New("postgres: outbox dispatch limit must be greater than zero")
	}
	tx, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("postgres: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // Commit 之后是 no-op

	rows, err := tx.QueryContext(ctx, `
		SELECT id, topic, key, payload::text
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY id
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, fmt.Errorf("postgres: select outbox: %w", err)
	}
	var events []outbox.Event
	var ids []int64
	for rows.Next() {
		var (
			id int64
			ev outbox.Event
		)
		if err := rows.Scan(&id, &ev.Topic, &ev.Key, &ev.Payload); err != nil {
			rows.Close()
			return 0, fmt.Errorf("postgres: scan outbox: %w", err)
		}
		events = append(events, ev)
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("postgres: iterate outbox: %w", err)
	}
	if len(events) == 0 {
		return 0, nil
	}

	for _, ev := range events {
		if err := publish(ctx, ev); err != nil {
			return 0, fmt.Errorf("postgres: publish outbox %s key %s: %w", ev.Topic, ev.Key, err)
		}
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids,
	); err != nil {
		return 0, fmt.Errorf("postgres: mark outbox published: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("postgres: commit: %w", err)
	}
	return len(events), nil
}
