// Package postgres 是订单与 outbox 的出站适配器（PostgreSQL）：打开连接池、执行迁移，
// 并实现领域层与应用层定义的两个端口——order.Repository 与 outbox.Store。
//
// 生命周期：连接池是被动资源，由 Wire 的 cleanup 关闭——装配中途失败时逆序释放，
// 正常路径在 igniti.Run 返回之后（各 unit 与 closer 都已收尾）执行。
package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/google/wire"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
	ignitisql "github.com/deeplooplabs/igniti/contrib/sql"

	// pgx 的 database/sql 驱动（驱动名 "pgx"）；连接池由 contrib/sql 打开。
	_ "github.com/jackc/pgx/v5/stdlib"
)

// ProviderSet 贡献连接池、订单仓储与 outbox 存储。接口绑定写在这里：
// 实现依赖领域与应用层定义的端口，组合根不需要认识具体类型。
var ProviderSet = wire.NewSet(
	Open,
	NewOrderRepository,
	NewOutbox,
	wire.Bind(new(order.Repository), new(*OrderRepository)),
	wire.Bind(new(outbox.Store), new(*Outbox)),
)

// startupTimeout 是启动期确认连通并执行迁移的总预算。
const startupTimeout = 10 * time.Second

// DB 是本服务的 PostgreSQL 连接池句柄：仓储经它执行 SQL，装配点用 Ping 做健康检查。
// 依赖图里只出现这个类型，*sql.DB 不出适配器包。
type DB struct {
	*sql.DB
}

// Ping 检查连通性；装配点把它注册成健康检查项。
func (db *DB) Ping(ctx context.Context) error { return db.DB.PingContext(ctx) }

// Open 打开连接池（此时尚未建连接），Ping 确认连通后执行幂等迁移——启动期就知道数据库够不够得着，
// 而不是等第一个请求。失败时自己关掉已打开的池。返回的 cleanup 交给 Wire。
func Open(ctx context.Context, cfg ignitisql.Config) (*DB, func(), error) {
	pool, err := ignitisql.Open(cfg)
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() { _ = pool.Close() }

	startupCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	if err := pool.PingContext(startupCtx); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("postgres: ping: %w", err)
	}
	if err := migrate(startupCtx, pool); err != nil {
		cleanup()
		return nil, nil, err
	}
	return &DB{DB: pool}, cleanup, nil
}
