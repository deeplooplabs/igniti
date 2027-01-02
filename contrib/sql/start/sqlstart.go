// Package sqlstart 是 contrib/sql 的 start 模块：一个普通 provider，由装配层按 orbit.data.database
// 这一段配置批量打开连接池，启动期 Ping 一遍、登记健康检查，关闭挂进 Bootstrap 的收尾。
//
// 配置段是应用配置里类型为 Config 的那一个字段（装配层按类型找到它，应用不必指出它在哪），
// 习惯上放在 orbit.data.database。它是一个以库名为键的映射，名字由应用自定，取库时用它：
//
//	type Data struct {
//	    Database  sqlstart.Config `yaml:"database"`
//	}
//
//	data:
//	  database:
//	    main:
//	      driver: mysql
//	      dsn: ${MAIN_DSN}
//	      pool:
//	        max_open_conns: 20
//	        max_idle_conns: 5
//	        conn_max_lifetime: 30m
//	        conn_max_idle_time: 5m
//	    readonly:
//	      driver: mysql
//	      dsn: ${READONLY_DSN}
//	      pool: {}
//
// 用法只有两步：把 New 登记进 start.Provide（要选项就再登记一个 []Option 的 provider），业务构造函数
// 把 *Databases 声明成参数、按名字取库。
//
//	boot, abort, err := start.New(ctx, cfg, start.Provide(
//	    sqlstart.New,
//	    start.Value([]sqlstart.Option{sqlstart.WithLogging()}),
//	    newOrderRepo,
//	))
//	if err != nil {
//	    return err // 驱动没注册、数据库连不上都在这里报，不会拖到第一次查询
//	}
//	defer abort()
//	return boot.Run()
//
//	func NewOrderRepo(dbs *sqlstart.Databases) (*OrderRepo, error) {
//	    db, err := dbs.Get("main")
//	    if err != nil {
//	        return nil, err
//	    }
//	    ...
//	}
//
// Build 按库名排序（映射的迭代顺序不确定，排序让日志与收尾顺序可复现）做四件事：
// 先校验全部配置，再逐个 orbitsql.Open 并登记关闭，全部打开后 Ping 一遍，最后每个库登记一个
// 名为 db.<库名> 的健康检查。driver 与 dsn 必填、连接池字段不许为负，这些校验沿用 contrib/sql；
// 驱动本身由应用 import 注册。连接池在 unit 全部停止之后、Run 返回之前按打开的逆序关闭。
//
// 机密不要写进文件：映射不参与环境变量覆盖（contrib/config 只按 env tag 覆盖 struct 字段，进不了 map，
// 库名与每个库的字段都一样），DSN 这类值在 YAML 里用 ${VAR} 占位符引用环境变量。
package sqlstart

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	orbitsql "github.com/deeplooplabs/orbit/contrib/sql"
	"github.com/deeplooplabs/orbit/contrib/start"
)

// defaultPingTimeout 是启动期全部 Ping 共用的一份预算：给"启动最多等多久"一个上界，
// 与就绪探针给全部检查项共用一份预算是同一个直觉。ctx 先取消则以它为准。
const defaultPingTimeout = 10 * time.Second

// checkPrefix 是登记健康检查时的名字前缀：库 main 的检查项叫 db.main，就绪探针的响应体里按它出现。
const checkPrefix = "db."

// Config 是数据库配置段（orbit.data.database）：键是库名，由应用自定，取库时用它。
// 一段都不写（nil 或空映射）表示没有数据库：Build 什么都不做。
type Config map[string]Database

// Database 是一个连接池的配置。
type Database struct {
	// Driver 是驱动名，必填：驱动本身由应用 import 注册（如 _ "github.com/jackc/pgx/v5/stdlib"）。
	Driver string `yaml:"driver" json:"driver"`
	// DSN 是数据源名，必填；格式由驱动定义。
	DSN string `yaml:"dsn" json:"dsn"`
	// Pool 是连接池参数。
	Pool Pool `yaml:"pool" json:"pool"`
}

// Pool 是连接池参数，字段与 orbitsql.Config 的连接池字段一一对应。
// 零值 = 未设置（保持 database/sql 的默认值），负数在 Build 时报错。
type Pool struct {
	// MaxOpenConns 是最大同时打开的连接数（默认不限）。
	MaxOpenConns int `yaml:"max_open_conns" json:"max_open_conns"`
	// MaxIdleConns 是最大空闲连接数（默认 2）。
	MaxIdleConns int `yaml:"max_idle_conns" json:"max_idle_conns"`
	// ConnMaxLifetime 是单个连接最长可复用时间（默认不限）。
	ConnMaxLifetime time.Duration `yaml:"conn_max_lifetime" json:"conn_max_lifetime"`
	// ConnMaxIdleTime 是连接最长空闲时间（默认不限）。
	ConnMaxIdleTime time.Duration `yaml:"conn_max_idle_time" json:"conn_max_idle_time"`
}

// config 把一段配置翻译成 orbitsql.Config。
func (c Database) config() orbitsql.Config {
	return orbitsql.Config{
		Driver:          c.Driver,
		DSN:             c.DSN,
		MaxOpenConns:    c.Pool.MaxOpenConns,
		MaxIdleConns:    c.Pool.MaxIdleConns,
		ConnMaxLifetime: c.Pool.ConnMaxLifetime,
		ConnMaxIdleTime: c.Pool.ConnMaxIdleTime,
	}
}

// New 是数据库 starter 的 provider：配置段 + Bootstrap（+ 选项）→ 建好的 *Databases。
// 登记进 start.Provide；选项经一个 []Option 的 provider 注入（见 start.Value 的文档）。
// 装配层按依赖关系排在依赖它的业务构造函数之前调用它。
func New(cfg Config, b *start.Bootstrap, opts ...Option) (*Databases, error) {
	d := newDatabases(cfg)
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	if err := d.Build(b.Context(), b); err != nil {
		return nil, err
	}
	return d, nil
}

// Option 定制 starter 的产物，在 Build 之前作用在 *Databases 上：
// 经一个 []Option 的 provider 注入（start.Value([]sqlstart.Option{...})）。
type Option func(*Databases)

// WithHook 给每个连接池接上驱动层中间件（orbitsql.WithHook）：按传入顺序嵌套，先传入者最外层。
// WithLogging 的日志钩子排在所有中间件的最外面。
func WithHook(hooks ...orbitsql.Hook) Option {
	return func(d *Databases) {
		d.hooks = append(d.hooks, hooks...)
	}
}

// WithLogging 给每个连接池接上 contrib/sql 的日志钩子（orbitsql.Logging）：每次调用记一行
// Debug（成功）或 Error（失败），可以用 orbitsql.WithSlowThreshold / WithArgs 再调；不带选项就是
// 默认的调用日志。
//
// 日志器取装配层的（start.Config.Logging），所以它只能经 starter 开：日志器在 Build 时才有，
// 自己调 orbitsql.Logging 的话得先有 Bootstrap。成功的调用记在 Debug 级：logging.level 默认是 info，
// 要看它们得把级别调到 debug（启动时写 logging.level，或运行期改日志器级别的动态来源）。
func WithLogging(opts ...orbitsql.LoggingOption) Option {
	return func(d *Databases) {
		d.logging = true
		d.logOpts = append(d.logOpts, opts...)
	}
}

// WithoutPing 关闭启动期 Ping。数据库在启动时未必可达时用它；健康检查照样登记，
// 连通性交给就绪探针——代价是连不上的库要到首次查询或探针时才暴露，而不是启用时就报错。
func WithoutPing() Option {
	return func(d *Databases) {
		d.ping = false
	}
}

// Databases 是全部连接池的集合：Build 之后用 Get 按名字取。
// 它是 starter 的产物，经 Starter.Get（或 Provide）拿到，不要自己构造。
type Databases struct {
	cfg Config

	hooks    []orbitsql.Hook          // WithHook
	logging  bool                     // WithLogging：Build 时接上日志钩子，排在最外层
	logOpts  []orbitsql.LoggingOption // WithLogging 的选项
	ping     bool
	pingWait time.Duration // 启动期全部 Ping 共用的预算

	dbs   map[string]*sql.DB
	built bool // Build 成功走到末尾
}

// newDatabases 是 starter 的构造函数：只存配置，不连接、不校验（两件事都在 Build 里）。
func newDatabases(cfg Config) *Databases {
	return &Databases{
		cfg:      maps.Clone(cfg),
		ping:     true,
		pingWait: defaultPingTimeout,
		dbs:      make(map[string]*sql.DB, len(cfg)),
	}
}

// Build 是 starter 的装配步骤：校验全部配置 → 逐个打开并登记关闭 → Ping → 登记健康检查。
// 配置非法、驱动未注册、数据库连不上都在这里同步报错，由装配层原样归到 starter 名下。
func (d *Databases) Build(ctx context.Context, b start.Builder) error {
	names := d.Names()

	// 先校验全部配置：任何一个写错都不打开连接，不留半开的资源。
	configs := make([]orbitsql.Config, len(names))
	for i, name := range names {
		c := d.cfg[name].config()
		if err := c.Validate(); err != nil {
			return fmt.Errorf("sqlstart: database %q: %w", name, err)
		}
		configs[i] = c
	}
	hooks, err := d.hooksFor(b.Logger())
	if err != nil {
		return fmt.Errorf("sqlstart: logging: %w", err)
	}

	for i, name := range names {
		db, err := orbitsql.Open(configs[i], orbitsql.WithHook(hooks...))
		if err != nil {
			return fmt.Errorf("sqlstart: database %q: %w", name, err)
		}
		// 资源一建好就登记：后面的库再失败，由 Abort 逆序关掉已经打开的。
		if err := b.Closer(&dbCloser{name: name, db: db}); err != nil {
			_ = db.Close()
			return err
		}
		d.dbs[name] = db
	}

	// 启动期连通性检查：orbitsql.Open 不建立连接，不 Ping 的话连不上要等到第一次查询才发现。
	if d.ping {
		pingCtx, cancel := context.WithTimeout(ctx, d.pingWait)
		defer cancel()
		for _, name := range names {
			if err := d.dbs[name].PingContext(pingCtx); err != nil {
				return fmt.Errorf("sqlstart: database %q: ping: %w", name, err)
			}
		}
	}

	// 每个库一个检查项，就绪探针按它逐项报告。
	for _, name := range names {
		if err := b.Check(checkPrefix+name, d.dbs[name].PingContext); err != nil {
			return err
		}
	}

	d.built = true
	b.Logger().Debug("sqlstart: databases ready", "databases", names, "ping", d.ping)
	return nil
}

// hooksFor 拼出交给 orbitsql.Open 的中间件：WithLogging 的日志钩子在最外面（它量的才是整次调用，
// 见 orbitsql.Logging），其后是 WithHook 传入的。
func (d *Databases) hooksFor(logger *slog.Logger) ([]orbitsql.Hook, error) {
	if !d.logging {
		return d.hooks, nil
	}
	opts := make([]orbitsql.LoggingOption, 0, len(d.logOpts)+1)
	opts = append(opts, d.logOpts...)
	logging, err := orbitsql.Logging(append(opts, orbitsql.WithLogger(logger))...)
	if err != nil {
		return nil, err
	}
	return append([]orbitsql.Hook{logging}, d.hooks...), nil
}

// Get 按名字取连接池。名字没有配置、或还没经过 New 装配时返回错误。
func (d *Databases) Get(name string) (*sql.DB, error) {
	if !d.built {
		return nil, errors.New("sqlstart: databases are not built: take *Databases from the container (sqlstart.New)")
	}
	db, ok := d.dbs[name]
	if !ok {
		return nil, fmt.Errorf("sqlstart: database %q is not configured (configured: %s)", name, list(d.Names()))
	}
	return db, nil
}

// Names 返回全部库名，按字典序。
func (d *Databases) Names() []string {
	return slices.Sorted(maps.Keys(d.cfg))
}

// list 把库名排成一行（错误信息用）；一个库都没配置时说 none。
func list(names []string) string {
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ", ")
}

// dbCloser 关掉连接池。db.Close 会等在途查询结束，所以它跑在 unit 全部停止之后，
// 并受 Bootstrap 的 close_timeout 预算约束。
type dbCloser struct {
	name string
	db   *sql.DB
}

func (c *dbCloser) String() string { return checkPrefix + c.name }

func (c *dbCloser) Close(context.Context) error { return c.db.Close() }
