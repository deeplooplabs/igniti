package postgres

import (
	"context"
	"database/sql"
	"fmt"
)

// migrate 在启动期执行一次幂等建表。
//
// 示例为了“clone 即跑”不引入迁移框架。真实项目请换成显式的迁移工具（golang-migrate、goose 等），
// 在部署流程里先于服务执行：启动期建表在多实例同时首启时可能撞上 DDL 并发，
// 也让服务账号拿到了它不需要的 DDL 权限。
func migrate(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("postgres: migrate: %w", err)
	}
	return nil
}

// schema 是订单与 outbox 的表结构。
//
// outbox 与业务表在同一个库里，事件才能和业务写入落进同一个事务。published_at 为空的行是待投递的，
// 部分索引让 relay 的扫描不随已发布事件的累积而变慢。
const schema = `
CREATE TABLE IF NOT EXISTS orders (
    id         TEXT PRIMARY KEY,
    amount     BIGINT NOT NULL CHECK (amount > 0),
    status     TEXT   NOT NULL DEFAULT 'created',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL PRIMARY KEY,
    aggregate_id TEXT NOT NULL,
    topic        TEXT NOT NULL,
    key          TEXT NOT NULL,
    payload      JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox (id) WHERE published_at IS NULL;
`
