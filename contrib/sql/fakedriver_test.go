package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 测试用假驱动，覆盖驱动可选接口的三种组合（模块零第三方依赖，不引测试专用库）：
//
//	full   —— modern 驱动（DriverContext）+ 全接口连接（Queryer/QueryerContext、
//	          Execer/ExecerContext、ConnBeginTx、ConnPrepareContext、Pinger、Validator、
//	          SessionResetter；语句实现 StmtExecContext / StmtQueryContext）。
//	legacy —— legacy 驱动（无 DriverContext）+ 只有 legacy 接口的连接
//	          （Queryer / Execer、legacy Prepare / Begin；无任何 ctx 接口）。
//	bare   —— legacy 驱动 + 无 Queryer/Execer 的连接（Query/Exec 必须走 Prepare 回退）。
//	plain  —— modern 驱动最常见的形态：只有带 ctx 的数据面接口，没有 NamedValueChecker、
//	          池管理面接口与任何 legacy 接口；语句 NumInput = 1、没有 ColumnConverter。
//	conv   —— 同 plain，但预编译语句带 driver.ColumnConverter。
//
// 全部连接共享一个 connCore 记录驱动层收到的东西；DSN 决定连接行为：
//	DSN 含 "slow"    —— 查询前睡 60ms（慢调用日志测试用）。
//	DSN 为 "bad-dsn" —— 驱动打开失败（DriverContext 的 DSN 解析错误路径）。
//	查询文本含 "boom" —— 该次调用返回错误。
//
// 注册名每次唯一（标准库注册表是全局的，重复注册同名 panic）。

var fakeRegCounter atomic.Int64

// registerFake 用唯一名注册假驱动（标准库注册表是全局的，重复注册同名会 panic），
// 返回驱动名与共享记录核心。dsn 决定连接行为（见文件头注释）。
func registerFake(t *testing.T, mode string) (string, *connCore) {
	t.Helper()
	core := &connCore{}
	name := fmt.Sprintf("fake-%s-%d", mode, fakeRegCounter.Add(1))
	switch mode {
	case "full":
		stdsql.Register(name, &modernFakeDriver{core: core})
	case "legacy":
		stdsql.Register(name, &legacyFakeDriver{core: core})
	case "bare":
		stdsql.Register(name, &bareFakeDriver{core: core})
	case "plain":
		stdsql.Register(name, &modernFakeDriver{core: core, plain: true})
	case "conv":
		stdsql.Register(name, &modernFakeDriver{core: core, plain: true, conv: true})
	default:
		t.Fatalf("unknown fake mode %q", mode)
	}
	return name, core
}

// newFakeDB 注册假驱动并按本包 Open 打开（opts 透传给 Open）。t.Cleanup 负责关闭。
func newFakeDB(t *testing.T, mode, dsn string, opts ...Option) (*stdsql.DB, *connCore) {
	t.Helper()
	name, core := registerFake(t, mode)
	db, err := Open(Config{Driver: name, DSN: dsn}, opts...)
	if err != nil {
		t.Fatalf("Open(%s) error = %v", mode, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, core
}

// —— 驱动层记录核心（所有连接共享；字段在锁内读写）——

type drvCall struct {
	query string
	args  []driver.Value
}

type connCore struct {
	mu         sync.Mutex
	queries    []drvCall // QueryContext / Query / Stmt.Query 收到的调用
	execs      []drvCall // ExecContext / Exec / Stmt.Exec 收到的调用
	prepares   []string
	begins     int
	commits    int
	rollbacks  int
	pings      int
	resets     int
	valids     int
	checks     int           // 连接的 CheckNamedValue 调用数（NamedValueChecker 透传用）
	stmtChecks int           // 语句的 CheckNamedValue 调用数
	sleep      time.Duration // query 前的睡眠（慢调用测试；构造期设置）
	ctxVals    []any         // QueryContext 收到的 ctx.Value(ctxKey{})

}

// coreSnapshot 是 connCore 的记录副本（供断言；锁外读）。
type coreSnapshot struct {
	queries    []drvCall
	execs      []drvCall
	prepares   []string
	begins     int
	commits    int
	rollbacks  int
	pings      int
	resets     int
	valids     int
	checks     int // 连接的 CheckNamedValue 调用数（NamedValueChecker 透传用）
	stmtChecks int // 语句的 CheckNamedValue 调用数
	ctxVals    []any
}

func (c *connCore) snapshot() coreSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return coreSnapshot{
		queries:    append([]drvCall(nil), c.queries...),
		execs:      append([]drvCall(nil), c.execs...),
		prepares:   append([]string(nil), c.prepares...),
		begins:     c.begins,
		commits:    c.commits,
		rollbacks:  c.rollbacks,
		pings:      c.pings,
		resets:     c.resets,
		valids:     c.valids,
		checks:     c.checks,
		stmtChecks: c.stmtChecks,
		ctxVals:    append([]any(nil), c.ctxVals...),
	}
}

func (c *connCore) recordQuery(ctx context.Context, query string, vals []driver.Value) {
	c.mu.Lock()
	c.queries = append(c.queries, drvCall{query: query, args: append([]driver.Value(nil), vals...)})
	if ctx != nil {
		if v := ctx.Value(ctxKey{}); v != nil {
			c.ctxVals = append(c.ctxVals, v)
		}
	}
	c.mu.Unlock()
}

func (c *connCore) recordExec(query string, vals []driver.Value) {
	c.mu.Lock()
	c.execs = append(c.execs, drvCall{query: query, args: append([]driver.Value(nil), vals...)})
	c.mu.Unlock()
}

func (c *connCore) exec(ctx context.Context, query string, vals []driver.Value) (driver.Result, error) {
	c.recordExec(query, vals)
	if strings.Contains(query, "boom") {
		return nil, errors.New("fake: exec failed")
	}
	return fakeResult(3), nil
}

func (c *connCore) query(ctx context.Context, query string, vals []driver.Value) (driver.Rows, error) {
	c.recordQuery(ctx, query, vals)
	if strings.Contains(query, "boom") {
		return nil, errors.New("fake: query failed")
	}
	c.mu.Lock()
	sleep := c.sleep
	c.mu.Unlock()
	if sleep > 0 {
		time.Sleep(sleep)
	}
	return &fakeRows{cols: []string{"n"}, data: [][]driver.Value{{int64(1)}}}, nil
}

func (c *connCore) prepare(query string) {
	c.mu.Lock()
	c.prepares = append(c.prepares, query)
	c.mu.Unlock()
}

func (c *connCore) add(field *int) {
	c.mu.Lock()
	*field++
	c.mu.Unlock()
}

func (c *connCore) setSleep(d time.Duration) {
	c.mu.Lock()
	c.sleep = d
	c.mu.Unlock()
}

// ctxKey 是断言"调用方 ctx 传到了驱动层"用的键。
type ctxKey struct{}

// —— 驱动与连接类型 ——

// modernFakeDriver 实现 Driver + DriverContext（走 OpenConnector 路径）。
type modernFakeDriver struct {
	core  *connCore
	plain bool // plain 模式：连接只有带 ctx 的数据面接口
	conv  bool // conv 模式：预编译语句带 driver.ColumnConverter
}

func (d *modernFakeDriver) Open(dsn string) (driver.Conn, error) {
	conn, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return conn.Connect(context.Background())
}

func (d *modernFakeDriver) OpenConnector(dsn string) (driver.Connector, error) {
	if dsn == "bad-dsn" {
		return nil, errors.New("fake: bad dsn")
	}
	return &fakeConnector{core: d.core, dsn: dsn, plain: d.plain, conv: d.conv}, nil
}

// legacyFakeDriver / bareFakeDriver 只实现 Driver（走 dsnConnector 路径）。
type legacyFakeDriver struct{ core *connCore }

func (d *legacyFakeDriver) Open(dsn string) (driver.Conn, error) {
	if dsn == "bad-dsn" {
		return nil, errors.New("fake: bad dsn")
	}
	return &legacyFakeConn{core: d.core}, nil
}

type bareFakeDriver struct{ core *connCore }

func (d *bareFakeDriver) Open(dsn string) (driver.Conn, error) {
	if dsn == "bad-dsn" {
		return nil, errors.New("fake: bad dsn")
	}
	return &bareFakeConn{core: d.core}, nil
}

type fakeConnector struct {
	core  *connCore
	dsn   string
	plain bool
	conv  bool
}

func (c *fakeConnector) Connect(context.Context) (driver.Conn, error) {
	if strings.Contains(c.dsn, "slow") {
		c.core.setSleep(60 * time.Millisecond) // 慢调用测试：查询前睡 60ms
	}
	if c.plain {
		if c.conv {
			return &convFakeConn{plainFakeConn: &plainFakeConn{core: c.core}}, nil
		}
		return &plainFakeConn{core: c.core}, nil
	}
	return &fullFakeConn{core: c.core}, nil
}

func (c *fakeConnector) Driver() driver.Driver {
	return &modernFakeDriver{core: c.core, plain: c.plain, conv: c.conv}
}

// CheckNamedValue 模拟 pgx：放行一切参数类型（数组等标准库默认转换器不认的类型）。
func (c *fullFakeConn) CheckNamedValue(*driver.NamedValue) error {
	c.core.add(&c.core.checks)
	return nil
}

// fullFakeConn：全接口连接（ctx 版 + legacy 版都有，验证两条路径都能走）。
type fullFakeConn struct{ core *connCore }

func (c *fullFakeConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	_ = ctx
	c.core.prepare(query)
	return &fullFakeStmt{core: c.core, query: query}, nil
}

func (c *fullFakeConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *fullFakeConn) Close() error { return nil }

func (c *fullFakeConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	_ = ctx
	_ = opts
	c.core.add(&c.core.begins)
	return &fakeTx{core: c.core}, nil
}

func (c *fullFakeConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *fullFakeConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.core.query(ctx, query, namedOf(args))
}

func (c *fullFakeConn) Query(query string, args []driver.Value) (driver.Rows, error) {
	return c.core.query(context.Background(), query, args)
}

func (c *fullFakeConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.core.exec(ctx, query, namedOf(args))
}

func (c *fullFakeConn) Exec(query string, args []driver.Value) (driver.Result, error) {
	return c.core.exec(context.Background(), query, args)
}

func (c *fullFakeConn) Ping(ctx context.Context) error {
	_ = ctx
	c.core.add(&c.core.pings)
	return nil
}

func (c *fullFakeConn) IsValid() bool { c.core.add(&c.core.valids); return true }

func (c *fullFakeConn) ResetSession(ctx context.Context) error {
	_ = ctx
	c.core.add(&c.core.resets)
	return nil
}

// legacyFakeConn：只有 legacy 接口（无任何 ctx 接口）。
type legacyFakeConn struct{ core *connCore }

func (c *legacyFakeConn) Prepare(query string) (driver.Stmt, error) {
	c.core.prepare(query)
	return &legacyFakeStmt{core: c.core, query: query}, nil
}

func (c *legacyFakeConn) Close() error { return nil }

func (c *legacyFakeConn) Begin() (driver.Tx, error) {
	c.core.add(&c.core.begins)
	return &fakeTx{core: c.core}, nil
}

func (c *legacyFakeConn) Query(query string, args []driver.Value) (driver.Rows, error) {
	return c.core.query(context.Background(), query, args)
}

func (c *legacyFakeConn) Exec(query string, args []driver.Value) (driver.Result, error) {
	return c.core.exec(context.Background(), query, args)
}

// bareFakeConn：没有 Queryer / Execer（Query / Exec 必须走 Prepare 回退）。
type bareFakeConn struct{ core *connCore }

func (c *bareFakeConn) Prepare(query string) (driver.Stmt, error) {
	c.core.prepare(query)
	return &legacyFakeStmt{core: c.core, query: query}, nil
}

func (c *bareFakeConn) Close() error { return nil }

func (c *bareFakeConn) Begin() (driver.Tx, error) {
	c.core.add(&c.core.begins)
	return &fakeTx{core: c.core}, nil
}

// —— 语句类型 ——

type fullFakeStmt struct {
	core  *connCore
	query string
}

func (s *fullFakeStmt) Close() error { return nil }

// NumInput：语句带一个占位符（测试里的预编译语句都是 "SELECT ?"）。真实驱动返回的是
// 占位符数，包装层对参数转换的处理要在这种形态下才暴露得出来。
func (s *fullFakeStmt) NumInput() int { return 1 }

// CheckNamedValue 模拟自带参数校验的语句：放行一切参数类型。
func (s *fullFakeStmt) CheckNamedValue(*driver.NamedValue) error {
	s.core.add(&s.core.stmtChecks)
	return nil
}

func (s *fullFakeStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.core.exec(ctx, s.query, namedOf(args))
}
func (s *fullFakeStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.core.exec(context.Background(), s.query, args)
}
func (s *fullFakeStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.core.query(ctx, s.query, namedOf(args))
}
func (s *fullFakeStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.core.query(context.Background(), s.query, args)
}

type legacyFakeStmt struct {
	core  *connCore
	query string
}

func (s *legacyFakeStmt) Close() error  { return nil }
func (s *legacyFakeStmt) NumInput() int { return -1 }
func (s *legacyFakeStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.core.exec(context.Background(), s.query, args)
}
func (s *legacyFakeStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.core.query(context.Background(), s.query, args)
}

// —— 事务与结果 ——

type fakeTx struct{ core *connCore }

func (t *fakeTx) Commit() error   { t.core.add(&t.core.commits); return nil }
func (t *fakeTx) Rollback() error { t.core.add(&t.core.rollbacks); return nil }

type fakeResult int64

func (r fakeResult) LastInsertId() (int64, error) { return 0, nil }
func (r fakeResult) RowsAffected() (int64, error) { return int64(r), nil }

type fakeRows struct {
	cols []string
	data [][]driver.Value
	i    int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.i])
	r.i++
	return nil
}

// namedOf 取 NamedValue 的值序列。
func namedOf(args []driver.NamedValue) []driver.Value {
	out := make([]driver.Value, len(args))
	for i, a := range args {
		out[i] = a.Value
	}
	return out
}

// —— plain：最常见的现代驱动形态 ——
//
// 只有带 ctx 的数据面接口：没有 legacy 接口、没有池管理面接口、没有 NamedValueChecker；
// 语句 NumInput = 1 且没有 ColumnConverter。

type plainFakeConn struct{ core *connCore }

func (c *plainFakeConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	_ = ctx
	c.core.prepare(query)
	return &plainFakeStmt{core: c.core, query: query}, nil
}

func (c *plainFakeConn) Close() error { return nil }

func (c *plainFakeConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	_ = ctx
	_ = opts
	c.core.add(&c.core.begins)
	return &fakeTx{core: c.core}, nil
}

func (c *plainFakeConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.core.query(ctx, query, namedOf(args))
}

func (c *plainFakeConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.core.exec(ctx, query, namedOf(args))
}

// legacy 入口是 driver.Conn / driver.Stmt 的必备方法，但这种形态下标准库只该走带 ctx 的
// 接口——调到这里就说明包装层把路走错了。
func (c *plainFakeConn) Prepare(string) (driver.Stmt, error) {
	panic("fake: legacy Conn.Prepare must not be called")
}

func (c *plainFakeConn) Begin() (driver.Tx, error) {
	panic("fake: legacy Conn.Begin must not be called")
}

type plainFakeStmt struct {
	core  *connCore
	query string
}

func (s *plainFakeStmt) Close() error  { return nil }
func (s *plainFakeStmt) NumInput() int { return 1 }

func (s *plainFakeStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.core.exec(ctx, s.query, namedOf(args))
}

func (s *plainFakeStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.core.query(ctx, s.query, namedOf(args))
}

func (s *plainFakeStmt) Exec([]driver.Value) (driver.Result, error) {
	panic("fake: legacy Stmt.Exec must not be called")
}

func (s *plainFakeStmt) Query([]driver.Value) (driver.Rows, error) {
	panic("fake: legacy Stmt.Query must not be called")
}

// —— conv：同 plain，但预编译语句带 driver.ColumnConverter ——

// convFakeConn 只把预编译出来的语句换成带列转换器的（其余同 plain）。
type convFakeConn struct{ *plainFakeConn }

func (c *convFakeConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	c.core.prepare(query)
	return &convFakeStmt{plainFakeStmt: &plainFakeStmt{core: c.core, query: query}}, nil
}

type convFakeStmt struct{ *plainFakeStmt }

func (s *convFakeStmt) ColumnConverter(int) driver.ValueConverter { return stringConverter{} }

// stringConverter 把任何参数转成字符串（标准库默认转换器绝不会这么做，驱动收到字符串就说明它的转换器生效了）。
type stringConverter struct{}

func (stringConverter) ConvertValue(v any) (driver.Value, error) { return fmt.Sprint(v), nil }
