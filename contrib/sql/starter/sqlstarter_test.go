package sqlstarter_test

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	orbitsql "github.com/deeplooplabs/orbit/contrib/sql"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
	"github.com/deeplooplabs/orbit/contrib/start"
)

// ---- 测试辅助 ----

// stubDriver 是测试用的最小 database/sql 驱动：不存数据，只数建过、关过多少连接。
// DSN 为 "down" 时连接失败，模拟数据库不可达。
type stubDriver struct {
	mu     sync.Mutex
	opened int
	closed int
}

var stubCounter atomic.Int64

// newStub 用唯一的名字注册一个 stubDriver（标准库的驱动注册表是全局的，重名会 panic）。
func newStub(t *testing.T) (string, *stubDriver) {
	t.Helper()
	drv := &stubDriver{}
	name := fmt.Sprintf("sqlstarter-stub-%d", stubCounter.Add(1))
	sql.Register(name, drv)
	return name, drv
}

func (d *stubDriver) Open(dsn string) (driver.Conn, error) {
	if dsn == "down" {
		return nil, errors.New("stub: connection refused")
	}
	d.mu.Lock()
	d.opened++
	d.mu.Unlock()
	return &stubConn{drv: d}, nil
}

// counts 返回建过 / 关过的连接数。
func (d *stubDriver) counts() (opened, closed int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.opened, d.closed
}

type stubConn struct{ drv *stubDriver }

func (c *stubConn) Prepare(string) (driver.Stmt, error) { return stubStmt{}, nil }
func (c *stubConn) Begin() (driver.Tx, error)           { return stubTx{}, nil }
func (c *stubConn) Ping(context.Context) error          { return nil }
func (c *stubConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return stubResult(0), nil
}
func (c *stubConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &stubRows{}, nil
}
func (c *stubConn) Close() error {
	c.drv.mu.Lock()
	c.drv.closed++
	c.drv.mu.Unlock()
	return nil
}

type stubStmt struct{}

func (stubStmt) Close() error                               { return nil }
func (stubStmt) NumInput() int                              { return -1 }
func (stubStmt) Exec([]driver.Value) (driver.Result, error) { return stubResult(0), nil }
func (stubStmt) Query([]driver.Value) (driver.Rows, error)  { return &stubRows{}, nil }

type stubTx struct{}

func (stubTx) Commit() error   { return nil }
func (stubTx) Rollback() error { return nil }

type stubResult int64

func (r stubResult) LastInsertId() (int64, error) { return 0, nil }
func (r stubResult) RowsAffected() (int64, error) { return int64(r), nil }

// stubRows 是空结果集。
type stubRows struct{}

func (r *stubRows) Columns() []string         { return []string{"n"} }
func (r *stubRows) Close() error              { return nil }
func (r *stubRows) Next([]driver.Value) error { return io.EOF }

// appConfig 是最小的应用配置：装配层按类型找配置段，start.Config 与 sqlstarter.Config 各占一个字段。
type appConfig struct {
	start.Config
	Databases sqlstarter.Config
}

// newBootstrap 建一个 Bootstrap：配置是 cfg，带上 opts，装配必须成功。
func newBootstrap(t *testing.T, ctx context.Context, cfg any, opts ...start.Option) *start.Bootstrap {
	t.Helper()
	boot, abort, err := start.New(ctx, cfg, append([]start.Option{start.WithWriter(io.Discard)}, opts...)...)
	if err != nil {
		t.Fatalf("start.New() = %v", err)
	}
	t.Cleanup(abort)
	return boot
}

// newBoot 建一个还没启用任何 starter 的 Bootstrap。
func newBoot(t *testing.T, ctx context.Context) *start.Bootstrap {
	t.Helper()
	return newBootstrap(t, ctx, appConfig{})
}

// customized 把带 opts 的 starter 声明出来。
func customized(opts ...sqlstarter.Option) *start.Starter[sqlstarter.Config, *sqlstarter.Databases] {
	return start.WithOptions(sqlstarter.Starter, opts...)
}

// use 建一个 Bootstrap 并启用数据库 starter（带上 opts），启用必须成功。
func use(t *testing.T, ctx context.Context, cfg sqlstarter.Config, opts ...sqlstarter.Option) (*start.Bootstrap, *sqlstarter.Databases) {
	t.Helper()
	boot := newBootstrap(t, ctx, appConfig{Databases: cfg}, start.With(customized(opts...)))
	return boot, sqlstarter.Starter.Get(boot)
}

// ---- 声明与配置段 ----

func TestStarter_Name(t *testing.T) {
	if got, want := sqlstarter.Starter.Name(), "sql"; got != want {
		t.Errorf("Name() = %q, want %q", got, want)
	}
}

// 配置段按类型找：放在配置的哪一层都行，应用不必指出它在哪。
func TestDatabases_SectionIsFoundByType(t *testing.T) {
	name, _ := newStub(t)
	cfg := struct {
		start.Config
		Orbit struct {
			Data struct {
				Databases sqlstarter.Config `yaml:"databases"`
			} `yaml:"data"`
		} `yaml:"orbit"`
	}{}
	cfg.Orbit.Data.Databases = sqlstarter.Config{"main": {Driver: name, DSN: "file:main"}}

	boot := newBootstrap(t, context.Background(), cfg, start.With(sqlstarter.Starter))
	if got, want := sqlstarter.Starter.Get(boot).Names(), []string{"main"}; !slices.Equal(got, want) {
		t.Errorf("Names() = %v, want %v", got, want)
	}
}

// 声明了 starter 却没给它留配置段：构造任何东西之前就报错，并说明该怎么加。
func TestDatabases_SectionIsRequired(t *testing.T) {
	_, _, err := start.New(context.Background(), struct{ start.Config }{}, start.With(sqlstarter.Starter))
	want := "start: sql: config has no section of type sqlstarter.Config: add a field of that type to the config passed to start.New"
	if err == nil || err.Error() != want {
		t.Errorf("start.New() = %v\nwant %s", err, want)
	}
}

// ---- 正常路径 ----

func TestDatabases_Build(t *testing.T) {
	name, drv := newStub(t)
	cfg := sqlstarter.Config{
		"readonly": {Driver: name, DSN: "file:readonly"},
		"main":     {Driver: name, DSN: "file:main", Pool: sqlstarter.Pool{MaxOpenConns: 10, MaxIdleConns: 4}},
	}
	boot, dbs := use(t, context.Background(), cfg)

	if got, want := dbs.Names(), []string{"main", "readonly"}; !slices.Equal(got, want) {
		t.Errorf("Names() = %v, want %v（按字典序）", got, want)
	}

	main, err := dbs.Get("main")
	if err != nil {
		t.Fatalf("Get(main) = %v", err)
	}
	readonly, err := dbs.Get("readonly")
	if err != nil {
		t.Fatalf("Get(readonly) = %v", err)
	}
	// 连接池参数到达了连接池；没设置的保持 database/sql 的默认值（不限）。
	if got := main.Stats().MaxOpenConnections; got != 10 {
		t.Errorf("main 的 MaxOpenConnections = %d, want 10", got)
	}
	if got := readonly.Stats().MaxOpenConnections; got != 0 {
		t.Errorf("readonly 的 MaxOpenConnections = %d, want 0（未设置）", got)
	}

	// 启动期 Ping 过：两个库都建过连接。
	if opened, _ := drv.counts(); opened < 2 {
		t.Errorf("建立的连接 = %d, want 至少 2（每个库 Ping 过一次）", opened)
	}

	// 每个库一个检查项，名字是 db.<库名>，此刻全部通过。
	report := boot.Health().Report(context.Background())
	if len(report) != 2 || report["db.main"] != nil || report["db.readonly"] != nil {
		t.Errorf("健康检查 = %v, want db.main 与 db.readonly 各一项且全部通过", report)
	}
}

func TestDatabases_ClosedAfterRun(t *testing.T) {
	name, drv := newStub(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boot, dbs := use(t, ctx, sqlstarter.Config{"main": {Driver: name, DSN: "file:main"}})
	if err := boot.Unit("tick", orbit.UnitFunc(func(context.Context) error { return nil })); err != nil {
		t.Fatalf("Unit() = %v", err)
	}

	// unit 自然结束 → Run 走完整关停 → 返回时连接池已经关了。
	if err := boot.Run(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	db, err := dbs.Get("main")
	if err != nil {
		t.Fatalf("Run 之后 Get(main) = %v", err)
	}
	if err := db.PingContext(context.Background()); err == nil {
		t.Error("Run 返回后连接池仍然可用，want 已关闭")
	}
	if opened, closed := drv.counts(); opened == 0 || opened != closed {
		t.Errorf("连接 建立 %d / 关闭 %d, want 建过的全部关闭", opened, closed)
	}
}

func TestDatabases_EmptyConfig(t *testing.T) {
	for _, cfg := range []sqlstarter.Config{nil, {}} {
		boot, dbs := use(t, context.Background(), cfg)
		if got := dbs.Names(); len(got) != 0 {
			t.Errorf("Names() = %v, want 空", got)
		}
		if got := len(boot.Health().Report(context.Background())); got != 0 {
			t.Errorf("健康检查 %d 项, want 0", got)
		}
		_, err := dbs.Get("main")
		if want := `sqlstarter: database "main" is not configured (configured: none)`; err == nil || err.Error() != want {
			t.Errorf("Get(main) = %v\nwant %s", err, want)
		}
	}
}

// ---- 取库 ----

func TestDatabases_Get(t *testing.T) {
	name, _ := newStub(t)
	_, dbs := use(t, context.Background(), sqlstarter.Config{"main": {Driver: name, DSN: "file:main"}})

	if db, err := dbs.Get("main"); db == nil || err != nil {
		t.Errorf("Get(main) = %v, %v, want 连接池", db, err)
	}
	if db, err := dbs.Get("replica"); db != nil || err == nil || err.Error() != `sqlstarter: database "replica" is not configured (configured: main)` {
		t.Errorf("Get(replica) = %v, %v", db, err)
	}

	// 没经过 Build 的零值产物：取库报错，而不是给出一个 nil 池。
	var zero sqlstarter.Databases
	if db, err := zero.Get("main"); db != nil || err == nil || err.Error() != "sqlstarter: databases are not built: take them from sqlstarter.Starter (Get) or Provide" {
		t.Errorf("没启用时 Get(main) = %v, %v", db, err)
	}
}

// ---- 失败路径 ----

func TestDatabases_InvalidConfig(t *testing.T) {
	const badDriver = "sqlstarter-no-such-driver"
	cases := []struct {
		name string
		cfg  sqlstarter.Config
		want string
	}{
		{
			name: "driver 未填",
			cfg:  sqlstarter.Config{"main": {DSN: "file:main"}},
			want: `start: sql: sqlstarter: database "main": sql: driver is required`,
		},
		{
			name: "dsn 未填",
			cfg:  sqlstarter.Config{"main": {Driver: "x"}},
			want: `start: sql: sqlstarter: database "main": sql: dsn is required`,
		},
		{
			name: "连接池字段为负",
			cfg:  sqlstarter.Config{"main": {Driver: "x", DSN: "file:main", Pool: sqlstarter.Pool{MaxOpenConns: -1}}},
			want: `start: sql: sqlstarter: database "main": sql: max_open_conns must not be negative, got -1`,
		},
		{
			name: "驱动没有注册",
			cfg:  sqlstarter.Config{"main": {Driver: badDriver, DSN: "file:main"}},
			want: `start: sql: sqlstarter: database "main": sql: unknown driver "` + badDriver + `" (forgotten import?)`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			name, drv := newStub(t)
			// 排在后面的库配置没问题：校验先于打开，它不该被打开。
			cfg := maps.Clone(c.cfg)
			cfg["zzz"] = sqlstarter.Database{Driver: name, DSN: "file:zzz"}

			// 经 start.With 声明：New 直接报错，不返回 Bootstrap。
			_, _, err := start.New(context.Background(), appConfig{Databases: cfg}, start.With(sqlstarter.Starter))
			if err == nil || err.Error() != c.want {
				t.Fatalf("start.New() = %v\nwant %s", err, c.want)
			}
			if opened, _ := drv.counts(); opened != 0 {
				t.Errorf("配置非法时打开了 %d 个连接, want 0（先校验全部配置）", opened)
			}

			// 经 Enable：失败即封口，Bootstrap 之后的启用都带着同一个原因。
			boot := newBootstrap(t, context.Background(), appConfig{Databases: cfg})
			if _, err := sqlstarter.Starter.Enable(boot); err == nil || err.Error() != c.want {
				t.Fatalf("Enable() = %v\nwant %s", err, c.want)
			}
			_, err = sqlstarter.Starter.Enable(boot)
			if !errors.Is(err, start.ErrSealed) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("封口后 Enable() = %v, want 包裹 ErrSealed 与原因 %s", err, c.want)
			}
		})
	}
}

func TestDatabases_PingFailure(t *testing.T) {
	want := `start: sql: sqlstarter: database "zzz": ping: stub: connection refused`
	config := func(name string) sqlstarter.Config {
		return sqlstarter.Config{
			"aaa": {Driver: name, DSN: "file:aaa"}, // 排在前面：先打开、Ping 通过
			"zzz": {Driver: name, DSN: "down"},     // 排在后面：Ping 失败
		}
	}

	t.Run("声明在 start.With 里：New 报错并回滚", func(t *testing.T) {
		name, drv := newStub(t)
		_, _, err := start.New(context.Background(), appConfig{Databases: config(name)}, start.With(sqlstarter.Starter))
		if err == nil || err.Error() != want {
			t.Fatalf("start.New() = %v\nwant %s", err, want)
		}
		// aaa 的连接池已经打开了：New 返回之前就回滚完。
		if opened, closed := drv.counts(); opened == 0 || opened != closed {
			t.Errorf("New 返回后连接 建立 %d / 关闭 %d, want 建过的全部关闭", opened, closed)
		}
	})

	t.Run("经 Enable：不回滚，等 Abort", func(t *testing.T) {
		name, drv := newStub(t)
		boot := newBootstrap(t, context.Background(), appConfig{Databases: config(name)})
		if _, err := sqlstarter.Starter.Enable(boot); err == nil || err.Error() != want {
			t.Fatalf("Enable() = %v\nwant %s", err, want)
		}
		// Enable 不回滚：aaa 的连接池还开着，等 Abort。
		opened, closed := drv.counts()
		if opened == 0 || closed != 0 {
			t.Fatalf("Enable 失败后连接 建立 %d / 关闭 %d, want 建过且都还开着", opened, closed)
		}
		if err := boot.Abort(); err != nil {
			t.Fatalf("Abort() = %v", err)
		}
		if opened, closed := drv.counts(); opened != closed {
			t.Errorf("Abort 之后连接 建立 %d / 关闭 %d, want 全部关闭", opened, closed)
		}
	})
}

func TestDatabases_WithoutPing(t *testing.T) {
	name, drv := newStub(t)
	boot, dbs := use(t, context.Background(),
		sqlstarter.Config{"main": {Driver: name, DSN: "down"}},
		sqlstarter.WithoutPing(),
	)

	// 关掉 Ping：连不上的库也能启用，连通性交给健康检查。
	if opened, _ := drv.counts(); opened != 0 {
		t.Errorf("建立的连接 = %d, want 0（没有 Ping）", opened)
	}
	if err := boot.Health().Report(context.Background())["db.main"]; err == nil {
		t.Error("健康检查 db.main = nil, want 连接失败")
	}
	if _, err := dbs.Get("main"); err != nil {
		t.Errorf("Get(main) = %v", err)
	}
}

// 装配到一半 ctx 被取消：Build 里剩下的 Ping 立刻以取消结束，不会继续等。
func TestDatabases_CancelledContext(t *testing.T) {
	name, _ := newStub(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boot := newBootstrap(t, ctx, appConfig{Databases: sqlstarter.Config{"main": {Driver: name, DSN: "file:main"}}})
	cancel()
	_, err := sqlstarter.Starter.Enable(boot)
	want := `start: sql: sqlstarter: database "main": ping: context canceled`
	if err == nil || err.Error() != want {
		t.Errorf("Enable() = %v\nwant %s", err, want)
	}
}

// ---- 中间件 ----

func TestDatabases_WithHook(t *testing.T) {
	name, _ := newStub(t)
	var mu sync.Mutex
	var seen []string
	hook := orbitsql.Hook{
		Exec: func(next orbitsql.ExecFunc) orbitsql.ExecFunc {
			return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
				mu.Lock()
				seen = append(seen, query)
				mu.Unlock()
				return next(ctx, query, args)
			}
		},
	}
	_, dbs := use(t, context.Background(), sqlstarter.Config{
		"main":     {Driver: name, DSN: "file:main"},
		"readonly": {Driver: name, DSN: "file:readonly"},
	}, sqlstarter.WithHook(hook))

	const stmt = "UPDATE accounts SET balance = 1"
	for _, n := range dbs.Names() {
		db, err := dbs.Get(n)
		if err != nil {
			t.Fatalf("Get(%s) = %v", n, err)
		}
		if _, err := db.ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("ExecContext(%s) = %v", n, err)
		}
	}
	// 中间件对每个库都生效。
	if len(seen) != 2 {
		t.Errorf("中间件看到的执行 = %d 次, want 2（每个库一次）", len(seen))
	}
	for _, q := range seen {
		if q != stmt {
			t.Errorf("中间件看到的语句 = %q, want %q", q, stmt)
		}
	}
}

// ---- 日志钩子 ----

// loggingBoot 启用数据库 starter，带上 opts，日志器开到 debug 并写进返回的缓冲区。
func loggingBoot(t *testing.T, cfg sqlstarter.Config, opts ...sqlstarter.Option) (*sqlstarter.Databases, *bytes.Buffer) {
	t.Helper()
	logs := &bytes.Buffer{}
	app := appConfig{
		Config:    start.Config{Logging: start.LoggingConfig{Level: "debug"}},
		Databases: cfg,
	}
	boot := newBootstrap(t, context.Background(), app, start.WithWriter(logs), start.With(customized(opts...)))
	return sqlstarter.Starter.Get(boot), logs
}

// WithLogging 用装配层的日志器给每个库接上 contrib/sql 的日志钩子。
func TestDatabases_WithLogging(t *testing.T) {
	name, _ := newStub(t)
	cfg := sqlstarter.Config{"main": {Driver: name, DSN: "file:main"}}
	const stmt = "UPDATE accounts SET balance = 1"

	t.Run("不带选项：默认的调用日志", func(t *testing.T) {
		dbs, logs := loggingBoot(t, cfg, sqlstarter.WithLogging())
		db, err := dbs.Get("main")
		if err != nil {
			t.Fatalf("Get(main) = %v", err)
		}
		if _, err := db.ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("ExecContext() = %v", err)
		}
		// 不带选项不等于没开：钩子照样接上。
		if out := logs.String(); !strings.Contains(out, "sql: exec") || !strings.Contains(out, stmt) {
			t.Errorf("日志 = %q, want 含 sql: exec 与语句", out)
		}
	})

	t.Run("带上 orbitsql 的选项", func(t *testing.T) {
		dbs, logs := loggingBoot(t, cfg, sqlstarter.WithLogging(orbitsql.WithArgs()))
		db, err := dbs.Get("main")
		if err != nil {
			t.Fatalf("Get(main) = %v", err)
		}
		if _, err := db.ExecContext(context.Background(), stmt, 42); err != nil {
			t.Fatalf("ExecContext() = %v", err)
		}
		if out := logs.String(); !strings.Contains(out, "sql: exec") || !strings.Contains(out, "args") {
			t.Errorf("日志 = %q, want 含 sql: exec 与参数", out)
		}
	})
}

// 日志钩子排在 WithHook 的中间件最外面：它量的耗时包含中间件花的时间，所以慢判定对得上。
func TestDatabases_WithLoggingIsOutermost(t *testing.T) {
	name, _ := newStub(t)
	const pause = 40 * time.Millisecond
	slowHook := orbitsql.Hook{
		Exec: func(next orbitsql.ExecFunc) orbitsql.ExecFunc {
			return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
				time.Sleep(pause)
				return next(ctx, query, args)
			}
		},
	}
	dbs, logs := loggingBoot(t,
		sqlstarter.Config{"main": {Driver: name, DSN: "file:main"}},
		sqlstarter.WithLogging(orbitsql.WithSlowThreshold(pause/2)),
		sqlstarter.WithHook(slowHook),
	)

	db, err := dbs.Get("main")
	if err != nil {
		t.Fatalf("Get(main) = %v", err)
	}
	if _, err := db.ExecContext(context.Background(), "SELECT 1"); err != nil {
		t.Fatalf("ExecContext() = %v", err)
	}
	// 钩子在中间件最外层才量得到 pause 这么久；被包在里面的话只有驱动那一点耗时，够不上阈值。
	if out := logs.String(); !strings.Contains(out, "level=WARN") || !strings.Contains(out, "threshold=") {
		t.Errorf("日志 = %q, want 慢调用记 Warn 并附 threshold", out)
	}
}

// 构造日志钩子出的错归到 starter 名下，并且不留半开的连接池。
func TestDatabases_LoggingErrorIsReported(t *testing.T) {
	name, drv := newStub(t)
	_, _, err := start.New(context.Background(),
		appConfig{Databases: sqlstarter.Config{"main": {Driver: name, DSN: "file:main"}}},
		start.With(customized(sqlstarter.WithLogging(orbitsql.WithSlowThreshold(-time.Second)))),
	)
	want := "start: sql: sqlstarter: logging: sql: logging slow threshold must not be negative, got -1s"
	if err == nil || err.Error() != want {
		t.Errorf("start.New() = %v\nwant %s", err, want)
	}
	if opened, _ := drv.counts(); opened != 0 {
		t.Errorf("打开了 %d 个连接, want 0", opened)
	}
}

// ---- Wire provider ----

func TestProvide(t *testing.T) {
	name, _ := newStub(t)
	cfg := sqlstarter.Config{"main": {Driver: name, DSN: "file:main"}}

	boot := newBootstrap(t, context.Background(), appConfig{Databases: cfg})
	dbs, err := sqlstarter.Provide(boot)
	if err != nil {
		t.Fatalf("Provide() = %v", err)
	}
	if got, want := dbs.Names(), []string{"main"}; !slices.Equal(got, want) {
		t.Errorf("Names() = %v, want %v", got, want)
	}
	if _, err := dbs.Get("main"); err != nil {
		t.Errorf("Get(main) = %v", err)
	}
	// Provide 产出的就是 starter 的产物：Get 取到的是同一个。
	if got := sqlstarter.Starter.Get(boot); got != dbs {
		t.Errorf("Get(boot) = %p, want Provide 产出的 %p", got, dbs)
	}
}

// 声明在 start.With 里的 starter 再经 Provide 投影成产物：不带定制，幂等，返回同一个。
func TestProvide_AfterDeclarationIsIdempotent(t *testing.T) {
	name, _ := newStub(t)
	cfg := sqlstarter.Config{"main": {Driver: name, DSN: "file:main"}}

	boot := newBootstrap(t, context.Background(), appConfig{Databases: cfg}, start.With(sqlstarter.Starter))
	dbs, err := sqlstarter.Provide(boot)
	if err != nil {
		t.Fatalf("Provide() = %v", err)
	}
	if got := sqlstarter.Starter.Get(boot); got != dbs {
		t.Errorf("Provide() = %p, want 已启用的产物 %p", dbs, got)
	}
}

func TestProvide_OnSealedBootstrap(t *testing.T) {
	boot := newBoot(t, context.Background())
	if err := boot.Abort(); err != nil {
		t.Fatalf("Abort() = %v", err)
	}
	dbs, err := sqlstarter.Provide(boot)
	if dbs != nil {
		t.Errorf("Provide() = %v, want nil", dbs)
	}
	if !errors.Is(err, start.ErrSealed) || err.Error() != "start: bootstrap is sealed: aborted" {
		t.Errorf("Provide() = %v, want start: bootstrap is sealed: aborted", err)
	}
}
