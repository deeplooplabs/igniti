// Package postgres 是订单与 outbox 的出站适配器（PostgreSQL）：取出连接池、执行迁移，
// 并实现领域层与应用层定义的两个端口——order.Repository 与 outbox.Store。
//
// 生命周期：连接池由 contrib/sql/starter 打开与关闭（启动期 Ping、db.main 健康检查也在它那里）；
// 本包不拥有连接池，只按名字取库、在启动期执行一次幂等迁移。连接池在 unit 全部停止之后、
// Run 返回之前关闭。
package postgres

import (
	"context"
	"database/sql"
	"time"

	"github.com/google/wire"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/domain/order"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"

	// pgx 的 database/sql 驱动（驱动名 "pgx"）；连接池由 sql starter 打开。
	_ "github.com/jackc/pgx/v5/stdlib"
)

// ProviderSet 贡献连接池句柄、订单仓储与 outbox 存储。接口绑定写在这里：
// 实现依赖领域与应用层定义的端口，组合根不需要认识具体类型。
var ProviderSet = wire.NewSet(
	Open,
	NewOrderRepository,
	NewOutbox,
	wire.Bind(new(order.Repository), new(*OrderRepository)),
	wire.Bind(new(outbox.Store), new(*Outbox)),
)

// Database 是本服务用到的库在 orbit.data.database 下的名字。就绪探针里对应的检查项叫 db.main。
const Database = "main"

// startupTimeout 是启动期执行迁移的预算。连通性在此之前已由 sql starter 确认过。
const startupTimeout = 10 * time.Second

// DB 是本服务的 PostgreSQL 连接池句柄：仓储经它执行 SQL。
// 依赖图里只出现这个类型，*sql.DB 不出适配器包。
type DB struct {
	*sql.DB
}

// Open 取出 sql starter 打开的连接池并执行幂等迁移——启动期就知道数据库够不够用，
// 而不是等第一个请求。库名没有配置时错误点名它；迁移失败时返回的错误让装配中止，
// 连接池不用自己关：它归 starter 所有。
func Open(ctx context.Context, dbs *sqlstarter.Databases) (*DB, error) {
	pool, err := dbs.Get(Database)
	if err != nil {
		return nil, err
	}
	startupCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	if err := migrate(startupCtx, pool); err != nil {
		return nil, err
	}
	return &DB{DB: pool}, nil
}
