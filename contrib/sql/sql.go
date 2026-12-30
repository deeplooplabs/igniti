// Package sql 处理 database/sql 的常见配置形态与常用钩子。
//
// 目录与模块路径为 contrib/sql（包名就是 sql，与标准库 database/sql 同名）：
// 同一文件同时引用两者时，标准库保持原名（import "database/sql"），本包起别名
// （ignitisql "github.com/deeplooplabs/igniti/contrib/sql"，与 ignitihttp / ignitilog 的写法一致）。
//
// 做什么：
//   - Config：driver + DSN + 连接池的常见形态（带 yaml/json tag，可直接 config.Load）。
//     连接池字段零值 = 未设置（不调用对应 setter，保持 sql.DB 默认：MaxOpen 不限、
//     MaxIdle 2、Lifetime / IdleTime 不限）；负数在 Validate / Open 构造期报错。
//   - Open：按 Config 打开 *sql.DB。不建立任何连接（与 sql.Open 同语义）；
//     启动期连通性检查由应用自己 db.PingContext(ctx)（探针注册 h.Register("postgres", db.PingContext)）。
//   - Hook：驱动层的中间件，形态与 web / messaging 一致（func(next) next，先传入者最外层）。
//     Open 的 WithHook 把它接进驱动层，拦数据面的调用（查询 / 执行 / 预编译 / 事务）——
//     改写入参、拒绝、重试、包装 driver.Rows 都是普通函数调用；
//     池管理面（Ping / IsValid / ResetSession）与连接、语句关闭原样透传。
//   - OpenConnector：校验 Config 并返回底层 driver.Connector（opts 里带 WithHook
//     时返回包装产物），供手动装配——自己喂 sql.OpenDB，或在前面叠一层外层包装
//     （如 otelsql.OpenDB）：*sql.DB 取不出自己的 connector，这是唯一的入口。
//   - Logging：把每次数据面调用记入 slog 的钩子（成功 Debug、慢 Warn、失败 Error；
//     参数默认不记——参数可能包含敏感数据）。
//
// 不做什么：
//   - 不做 ORM、查询构建器、连接重试或断路器（用成熟库，或写一个自己的中间件）。
//   - 不读环境变量 / os.Args / 配置文件，不调 slog.SetDefault，不 import 核心 igniti。
//     返回标准 *sql.DB，生命周期归调用方：run() 里 defer db.Close()；
//     DB 属于"简单资源"，DESIGN §3.3 的建议就是不注册 Closer、用 defer 收尾。
package sql

import (
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"
)

// Config 是打开 *sql.DB 的常见配置形态（可用 contrib/config 直接加载，含 yaml/json tag）。
// 零值字段取各字段注释标注的默认行为（DESIGN §15.2：结构体字段零值即"未设置"）。
type Config struct {
	// Driver 是驱动名（必填非空）：对应 sql.Open 的第一个参数，
	// 驱动本身由调用方 import 注册（如 _ "github.com/jackc/pgx/v5/stdlib"）。
	Driver string `yaml:"driver" json:"driver"`
	// DSN 是数据源名（必填非空），格式由驱动定义。
	DSN string `yaml:"dsn" json:"dsn"`
	// MaxOpenConns 最大同时打开的连接数。零值 = 未设置（不调用 SetMaxOpenConns，默认不限）；负数非法。
	MaxOpenConns int `yaml:"max_open_conns" json:"max_open_conns"`
	// MaxIdleConns 最大空闲连接数。零值 = 未设置（sql.DB 默认 2）；负数非法。
	// 要显式表达"不留空闲连接"（SetMaxIdleConns(0)）请直接对返回的 *sql.DB 调 setter：
	// 结构体字段区分不了"没写"与"写了 0"。
	MaxIdleConns int `yaml:"max_idle_conns" json:"max_idle_conns"`
	// ConnMaxLifetime 单个连接最长可复用时间。0 = 未设置（默认不限）；负数非法。
	ConnMaxLifetime time.Duration `yaml:"conn_max_lifetime" json:"conn_max_lifetime"`
	// ConnMaxIdleTime 连接最长空闲时间。0 = 未设置（默认不限）；负数非法。
	ConnMaxIdleTime time.Duration `yaml:"conn_max_idle_time" json:"conn_max_idle_time"`
}

// Validate 校验 Config：Driver / DSN 必填非空，连接池字段不许为负。
// 负数不折叠成零值——静默忽略会掩盖配置错误（非法值在构造期报错，不忽略、不钳制）。
func (c Config) Validate() error {
	switch {
	case c.Driver == "":
		return errors.New("sql: driver is required")
	case c.DSN == "":
		return errors.New("sql: dsn is required")
	case c.MaxOpenConns < 0:
		return fmt.Errorf("sql: max_open_conns must not be negative, got %d", c.MaxOpenConns)
	case c.MaxIdleConns < 0:
		return fmt.Errorf("sql: max_idle_conns must not be negative, got %d", c.MaxIdleConns)
	case c.ConnMaxLifetime < 0:
		return fmt.Errorf("sql: conn_max_lifetime must not be negative, got %s", c.ConnMaxLifetime)
	case c.ConnMaxIdleTime < 0:
		return fmt.Errorf("sql: conn_max_idle_time must not be negative, got %s", c.ConnMaxIdleTime)
	}
	return nil
}

// Option 配置 Open。
type Option func(*options)

type options struct {
	hooks []Hook
}

func newOptions(opts ...Option) *options {
	o := &options{}
	for _, fn := range opts {
		if fn != nil {
			fn(o)
		}
	}
	return o
}

// WithHook 应用驱动层中间件。可重复调用、也可一次传多个：按传入顺序嵌套，先传入者
// 最外层。没填任何中间件的零值 Hook 等于没加。
func WithHook(hooks ...Hook) Option {
	return func(o *options) {
		o.hooks = append(o.hooks, hooks...)
	}
}

// Open 按 Config 打开数据库并应用连接池配置，返回标准 *sql.DB（不建立任何连接）。
//
//   - 没有中间件：等价 stdsql.Open + 连接池 setter（零值字段的语义见 Config）。
//   - 有中间件：探测路径同 OpenConnector，经 WrapConnector 把中间件接进驱动层（见 Hook）。
//
// 驱动名未注册、DSN 解析失败（实现 DriverContext 的驱动在打开时解析 DSN）在此时同步
// 报错；其余错误（网络、认证）照常延迟到首次连接。连通性检查由应用在启动期做：
//
//	db, err := ignitisql.Open(cfg, ignitisql.WithHook(h))
//	if err != nil { return err }
//	defer db.Close()
//	if err := db.PingContext(ctx); err != nil { return err }
//	_ = h.Register("postgres", db.PingContext)
//
// 有中间件时的探测性打开与 DSN 两次解析，见 OpenConnector 的文档注释。
func Open(cfg Config, opts ...Option) (*stdsql.DB, error) {
	o := newOptions(opts...)
	if !hasMiddleware(o.hooks) {
		if err := cfg.Validate(); err != nil {
			return nil, err
		}
		base, err := stdsql.Open(cfg.Driver, cfg.DSN) // 校验驱动名与 DSN；不建立连接
		if err != nil {
			return nil, err
		}
		applyPool(base, cfg)
		return base, nil
	}
	// 有中间件：探测与包装都在 OpenConnector（见其文档）。
	conn, err := OpenConnector(cfg, opts...)
	if err != nil {
		return nil, err
	}
	db := stdsql.OpenDB(conn)
	applyPool(db, cfg)
	return db, nil
}

// OpenConnector 校验 Config 并返回对应的 driver.Connector（不建立任何连接），供手动
// 装配使用：自己喂 stdsql.OpenDB，或在前面叠一层外层包装（如 otelsql.OpenDB——
// 中间件在内层、外层包装在外层）。*sql.DB 取不出自己的 connector，这是唯一的入口。
//
//	conn, err := ignitisql.OpenConnector(cfg, ignitisql.WithHook(h))
//	db := otelsql.OpenDB(conn, otelsql.WithTracerProvider(tp))
//
// 带 WithHook 时返回 WrapConnector 的产物（没填任何中间件时就是裸 connector）。驱动实现
// DriverContext 时用其 OpenConnector（DSN 解析错误在此同步报错，带 "sql: open
// connector:" 前缀）；否则返回与标准库行为一致的连接器（Connect 时才 drv.Open(dsn)）。
// 取驱动值需经一次探测性的 sql.Open，实现 DriverContext 的驱动会解析两次 DSN，
// 每进程一次、纯构造期开销。连接池设置不在 connector 上（池属于 *sql.DB；手动装配
// 路径的池设置由调用方自己做，零值 = 未设置的语义见 Config——只对 >0 的字段调 setter）。
func OpenConnector(cfg Config, opts ...Option) (driver.Connector, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	o := newOptions(opts...)
	base, err := stdsql.Open(cfg.Driver, cfg.DSN) // 校验驱动名与 DSN；不建立连接
	if err != nil {
		return nil, err
	}
	drv := base.Driver()
	_ = base.Close() // 探测用 DB 从未建立连接，Close 对空池是 no-op，仅释放内部状态
	conn, err := baseConnector(drv, cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("sql: open connector: %w", err)
	}
	return WrapConnector(conn, o.hooks...), nil
}

// applyPool 只对显式设置（> 0）的字段调用 setter；零值 = 未设置，保持 sql.DB 默认。
func applyPool(db *stdsql.DB, cfg Config) {
	if cfg.MaxOpenConns > 0 {
		db.SetMaxOpenConns(cfg.MaxOpenConns)
	}
	if cfg.MaxIdleConns > 0 {
		db.SetMaxIdleConns(cfg.MaxIdleConns)
	}
	if cfg.ConnMaxLifetime > 0 {
		db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	}
	if cfg.ConnMaxIdleTime > 0 {
		db.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)
	}
}

// baseConnector 从驱动值构造连接器：实现了 DriverContext 的驱动用其 OpenConnector
// （DSN 解析错误在此暴露，与 stdsql.Open 的内部路径一致），否则退回 dsnConnector。
func baseConnector(drv driver.Driver, dsn string) (driver.Connector, error) {
	if dctx, ok := drv.(driver.DriverContext); ok {
		c, err := dctx.OpenConnector(dsn)
		if err != nil {
			return nil, err
		}
		return c, nil
	}
	return &dsnConnector{drv: drv, dsn: dsn}, nil
}
