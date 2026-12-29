package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"io"
)

// WrapConnector 返回把 hooks 应用到 base 每个连接上的 driver.Connector（可直接
// stdsql.OpenDB 使用）。供调用方持有自己的连接器时使用（如 pgx stdlib 的
// OpenConnector 产物）；Open 对具名驱动走的是同一条包装路径（OpenConnector 为
// 该路径的导出入口）。
//
// hooks 里没有任何中间件时原样返回 base；base 为 nil 时 panic（装配期尽快暴露错误，
// 与 web.MountHealth 的处理一致——错误的连接器传给 OpenDB 只会在首次连接时才炸）。
func WrapConnector(base driver.Connector, hooks ...Hook) driver.Connector {
	if base == nil {
		panic("sql: WrapConnector requires a non-nil driver.Connector")
	}
	set := newHookSet(hooks)
	if set == nil {
		return base
	}
	return &hookConnector{base: base, set: set}
}

// 包装层必须保持可见的可选接口。
//
// database/sql 靠类型断言探测驱动对象上的可选接口。包装层实现了某条数据面接口，标准库
// 就只认包装层、不再看底层——所以底层有的能力包装层都得接住，漏一个就是「加了中间件
// 行为就变了」：
//   - 连接：ConnPrepareContext / ConnBeginTx / Queryer(Context) / Execer(Context) /
//     Pinger / Validator / SessionResetter / NamedValueChecker；
//   - 语句：StmtExecContext / StmtQueryContext / NamedValueChecker / ColumnConverter；
//   - 连接器：io.Closer（db.Close 会调）。
//
// NamedValueChecker 与 ColumnConverter 的接法不对称，原因见各自的注释。
var (
	_ driver.Conn               = (*hookConn)(nil)
	_ driver.ConnPrepareContext = (*hookConn)(nil)
	_ driver.ConnBeginTx        = (*hookConn)(nil)
	_ driver.QueryerContext     = (*hookConn)(nil)
	_ driver.Queryer            = (*hookConn)(nil)
	_ driver.ExecerContext      = (*hookConn)(nil)
	_ driver.Execer             = (*hookConn)(nil)
	_ driver.Pinger             = (*hookConn)(nil)
	_ driver.Validator          = (*hookConn)(nil)
	_ driver.SessionResetter    = (*hookConn)(nil)
	_ driver.NamedValueChecker  = (*hookConn)(nil)

	_ driver.Stmt              = (*hookStmt)(nil)
	_ driver.StmtExecContext   = (*hookStmt)(nil)
	_ driver.StmtQueryContext  = (*hookStmt)(nil)
	_ driver.NamedValueChecker = (*hookStmt)(nil)
	_ driver.ColumnConverter   = (*convStmt)(nil)
)

// dsnConnector 与标准库的 dsnConnector 同形：Connect 时 drv.Open(dsn)。
// 只用于未实现 DriverContext 的驱动（ctx 被忽略——这类驱动本来就没有带 ctx 的
// 打开路径，标准库同样忽略）。
type dsnConnector struct {
	drv driver.Driver
	dsn string
}

func (c *dsnConnector) Connect(context.Context) (driver.Conn, error) { return c.drv.Open(c.dsn) }
func (c *dsnConnector) Driver() driver.Driver                        { return c.drv }

type hookConnector struct {
	base driver.Connector
	set  *hookSet
}

// Connect 原样透传给 base（建立连接不经过中间件），并把数据面链绑到新连接上。
func (c *hookConnector) Connect(ctx context.Context) (driver.Conn, error) {
	base, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return newHookConn(base, c.set), nil
}

func (c *hookConnector) Driver() driver.Driver { return c.base.Driver() }

// Close 透传给实现了 io.Closer 的 base：database/sql 关闭 *sql.DB 时会调连接器的 Close，
// 包装层不实现它，底层连接器就永远收不到。base 不是 Closer 时返回 nil（等于没这回事）。
func (c *hookConnector) Close() error {
	if cl, ok := c.base.(io.Closer); ok {
		return cl.Close()
	}
	return nil
}

// DriverConn 返回 c 背后的驱动连接：c 是本包装层的连接时拆掉包装，否则原样返回。
// 装了中间件后，(*sql.Conn).Raw 交给回调的就是包装连接（类型未导出）——驱动特有的能力靠对驱动连接
// 做类型断言拿到（如 pgx 的 *pgx.Conn），包装层不该把这个口子堵上：
//
//	conn.Raw(func(dc any) error {
//		pgxC := ignitisql.DriverConn(dc.(driver.Conn)).(*pgx.Conn)
//		// ...
//		return nil
//	})
func DriverConn(c driver.Conn) driver.Conn {
	if hc, ok := c.(*hookConn); ok {
		return hc.base
	}
	return c
}

// —— 链的末端：对底层对象的那一次调用 ——
//
// 带 ctx 的接口优先。底层只有 legacy 接口时，回退规则与标准库自己的回退逐步一致
// （database/sql/ctxutil.go）：参数 driver.NamedValue → driver.Value 互转（带名字的参数报
// 同样的错）、ctx 已结束就不调驱动、legacy Begin 不支持的事务选项同样报错。包装层对
// 标准库实现了带 ctx 的接口，这些回退就从标准库挪到了这里——少一步，行为就变。
//
// query / exec 两条路都没有时末端为 nil，调用方直接返回 driver.ErrSkip（标准库按"未实现
// 直接执行"处理，退回 Prepare 路径）。这条合成的 ErrSkip 不是驱动调用，不经过中间件：
// 中间件不该先看到"一次失败的查询"，再看到一次真的执行。

// ctxDone 报告 ctx 是否已结束（Done 为 nil 的 ctx 恒为 false）。
func ctxDone(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func basePrepare(base driver.Conn) PrepareFunc {
	if pc, ok := base.(driver.ConnPrepareContext); ok {
		return pc.PrepareContext
	}
	return func(ctx context.Context, query string) (driver.Stmt, error) {
		stmt, err := base.Prepare(query)
		if err == nil && ctxDone(ctx) {
			stmt.Close()
			return nil, ctx.Err()
		}
		return stmt, err
	}
}

func baseQuery(base driver.Conn) QueryFunc {
	switch q := base.(type) {
	case driver.QueryerContext:
		return q.QueryContext
	case driver.Queryer:
		return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
			vals, err := namedToValues(args)
			if err != nil {
				return nil, err
			}
			if ctxDone(ctx) {
				return nil, ctx.Err()
			}
			return q.Query(query, vals)
		}
	default:
		return nil
	}
}

func baseExec(base driver.Conn) ExecFunc {
	switch e := base.(type) {
	case driver.ExecerContext:
		return e.ExecContext
	case driver.Execer:
		return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
			vals, err := namedToValues(args)
			if err != nil {
				return nil, err
			}
			if ctxDone(ctx) {
				return nil, ctx.Err()
			}
			return e.Exec(query, vals)
		}
	default:
		return nil
	}
}

// baseBeginTx 永远有：driver.Conn 必有 Begin。底层没有 ConnBeginTx 时标准库不会转交事务
// 选项，而是直接拒绝非默认值（ctxDriverBegin）——包装层实现了 ConnBeginTx，这道检查就
// 得自己做。
func baseBeginTx(base driver.Conn) BeginTxFunc {
	if bt, ok := base.(driver.ConnBeginTx); ok {
		return bt.BeginTx
	}
	return func(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
		if opts.Isolation != driver.IsolationLevel(stdsql.LevelDefault) {
			return nil, errors.New("sql: driver does not support non-default isolation level")
		}
		if opts.ReadOnly {
			return nil, errors.New("sql: driver does not support read-only transactions")
		}
		tx, err := base.Begin()
		if err == nil && ctxDone(ctx) {
			tx.Rollback()
			return nil, ctx.Err()
		}
		return tx, err
	}
}

// stmtQuery / stmtExec 是语句链的末端。语句已预编译，query 不再传给驱动。
func stmtQuery(base driver.Stmt) QueryFunc {
	if qc, ok := base.(driver.StmtQueryContext); ok {
		return func(ctx context.Context, _ string, args []driver.NamedValue) (driver.Rows, error) {
			return qc.QueryContext(ctx, args)
		}
	}
	return func(ctx context.Context, _ string, args []driver.NamedValue) (driver.Rows, error) {
		vals, err := namedToValues(args)
		if err != nil {
			return nil, err
		}
		if ctxDone(ctx) {
			return nil, ctx.Err()
		}
		return base.Query(vals)
	}
}

func stmtExec(base driver.Stmt) ExecFunc {
	if ec, ok := base.(driver.StmtExecContext); ok {
		return func(ctx context.Context, _ string, args []driver.NamedValue) (driver.Result, error) {
			return ec.ExecContext(ctx, args)
		}
	}
	return func(ctx context.Context, _ string, args []driver.NamedValue) (driver.Result, error) {
		vals, err := namedToValues(args)
		if err != nil {
			return nil, err
		}
		if ctxDone(ctx) {
			return nil, ctx.Err()
		}
		return base.Exec(vals)
	}
}

// namedValueChecker 返回连接的参数校验入口。实现了 driver.NamedValueChecker 的驱动
// （如 pgx）借它放行数组等标准库默认转换器不认的参数类型，所以必须接住。连接没有该
// 接口时返回 driver.ErrSkip——标准库据此退回默认转换（或列转换器），与"看不到该接口"
// 走的是同一条路（database/sql/convert.go 的 driverArgsConnLocked）。
func namedValueChecker(conn driver.Conn) func(*driver.NamedValue) error {
	if ck, ok := conn.(driver.NamedValueChecker); ok {
		return ck.CheckNamedValue
	}
	return func(*driver.NamedValue) error { return driver.ErrSkip }
}

// —— 连接 ——

// hookConn 包装驱动连接：数据面调用走中间件链，其余透传。
// 带 ctx 的接口始终实现（标准库只认它们）；legacy 接口同样实现并走同一条链，留给叠加在
// 本包装层外面的其他调用方——标准库见带 ctx 的接口不会走到它们。
type hookConn struct {
	base driver.Conn
	set  *hookSet

	prepare PrepareFunc // 永远有：driver.Conn 必有 Prepare
	beginTx BeginTxFunc // 永远有：driver.Conn 必有 Begin
	query   QueryFunc   // nil：base 既无 QueryerContext 也无 Queryer
	exec    ExecFunc    // 同上

	check func(*driver.NamedValue) error // base 的 NamedValueChecker，见 namedValueChecker
}

// newHookConn 把共享的中间件列绑到这条连接的驱动调用上（每个连接一次）。
func newHookConn(base driver.Conn, set *hookSet) *hookConn {
	c := &hookConn{base: base, set: set, check: namedValueChecker(base)}
	c.prepare = chain(basePrepare(base), set.prepare)
	c.beginTx = chain(baseBeginTx(base), set.beginTx)
	if last := baseQuery(base); last != nil {
		c.query = chain(last, set.query)
	}
	if last := baseExec(base); last != nil {
		c.exec = chain(last, set.exec)
	}
	return c
}

func (c *hookConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	stmt, err := c.prepare(ctx, query)
	if err != nil || stmt == nil {
		return nil, err
	}
	return newHookStmt(stmt, query, c), nil
}

func (c *hookConn) Close() error { return c.base.Close() }

// BeginTx 始终实现：否则底层驱动的 BeginTx 会被静默跳过、隔离级别等选项丢失。
func (c *hookConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.beginTx(ctx, opts)
	if err != nil || tx == nil {
		return nil, err
	}
	return newHookTx(tx, c.set), nil
}

func (c *hookConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.query == nil {
		return nil, driver.ErrSkip
	}
	return c.query(ctx, query, args)
}

func (c *hookConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.exec == nil {
		return nil, driver.ErrSkip
	}
	return c.exec(ctx, query, args)
}

// CheckNamedValue 见 namedValueChecker。
func (c *hookConn) CheckNamedValue(nv *driver.NamedValue) error { return c.check(nv) }

// —— legacy 入口：同一条链，ctx 为 context.Background() ——

func (c *hookConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *hookConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *hookConn) Query(query string, args []driver.Value) (driver.Rows, error) {
	return c.QueryContext(context.Background(), query, valuesToNamed(args))
}

func (c *hookConn) Exec(query string, args []driver.Value) (driver.Result, error) {
	return c.ExecContext(context.Background(), query, valuesToNamed(args))
}

// —— 池管理面：透传，不经过中间件 ——
//
// 三个接口都无条件实现：底层实现时透传；没实现时给出与「标准库看不到该接口」完全相同的
// 行为（Ping 不发请求、IsValid 恒真、ResetSession 无副作用）。就绪探针每几秒一次的 Ping
// 不该刷屏中间件。

// Ping 透传底层 Pinger；底层不实现时返回 nil（标准库对无 Pinger 的连接同样不发请求）。
func (c *hookConn) Ping(ctx context.Context) error {
	if p, ok := c.base.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

// IsValid 透传底层 Validator；底层不实现时视为有效（标准库不做该检查）。
func (c *hookConn) IsValid() bool {
	if v, ok := c.base.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

// ResetSession 透传底层 SessionResetter；底层不实现时为 no-op（标准库不做重置）。
func (c *hookConn) ResetSession(ctx context.Context) error {
	if s, ok := c.base.(driver.SessionResetter); ok {
		return s.ResetSession(ctx)
	}
	return nil
}

// —— 语句 ——

// hookStmt 包装预编译语句：查询 / 执行走中间件链（query 是应用预编译时传入的语句文本），
// 关闭与其余可选接口透传。
type hookStmt struct {
	base     driver.Stmt
	query    string // 应用预编译时传入的语句文本，进 Query / Exec 中间件
	runQuery QueryFunc
	runExec  ExecFunc
	check    func(*driver.NamedValue) error // 语句自己的 NamedValueChecker；没有则沿用连接的
}

// newHookStmt 在有中间件管语句的查询 / 执行时才包，否则原样返回驱动的语句。
func newHookStmt(base driver.Stmt, query string, c *hookConn) driver.Stmt {
	if !c.set.onStmt() {
		return base
	}
	s := &hookStmt{
		base:     base,
		query:    query,
		runQuery: chain(stmtQuery(base), c.set.query),
		runExec:  chain(stmtExec(base), c.set.exec),
		check:    c.check, // 标准库先看语句、再看连接：语句自己有 NamedValueChecker 时以它为准
	}
	if ck, ok := base.(driver.NamedValueChecker); ok {
		s.check = ck.CheckNamedValue
	}
	if _, ok := base.(driver.ColumnConverter); ok {
		return &convStmt{hookStmt: s}
	}
	return s
}

func (s *hookStmt) Close() error  { return s.base.Close() }
func (s *hookStmt) NumInput() int { return s.base.NumInput() }

func (s *hookStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.runQuery(ctx, s.query, args)
}

func (s *hookStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.runExec(ctx, s.query, args)
}

// CheckNamedValue 见 namedValueChecker 与 newHookStmt。
func (s *hookStmt) CheckNamedValue(nv *driver.NamedValue) error { return s.check(nv) }

func (s *hookStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), valuesToNamed(args))
}

func (s *hookStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), valuesToNamed(args))
}

// convStmt 是底层语句实现 driver.ColumnConverter 时的包装。
//
// 这个接口与 NamedValueChecker 相反，不能无条件实现、底层没有时再想办法：标准库见它
// 就会去取列转换器，拿到 nil 直接当转换器调用（nil 解引用）。所以只在底层有时才换成
// 这个类型。
type convStmt struct{ *hookStmt }

func (s *convStmt) ColumnConverter(idx int) driver.ValueConverter {
	return s.base.(driver.ColumnConverter).ColumnConverter(idx)
}

// —— 事务 ——

// hookTx 包装事务：提交 / 回滚走中间件链。driver.Tx 不带 ctx，链也不带。
type hookTx struct {
	commit   CommitFunc
	rollback RollbackFunc
}

// newHookTx 在有中间件管提交 / 回滚时才包，否则原样返回驱动的事务。
func newHookTx(base driver.Tx, set *hookSet) driver.Tx {
	if !set.onTx() {
		return base
	}
	return &hookTx{
		commit:   chain(CommitFunc(base.Commit), set.commit),
		rollback: chain(RollbackFunc(base.Rollback), set.rollback),
	}
}

func (t *hookTx) Commit() error   { return t.commit() }
func (t *hookTx) Rollback() error { return t.rollback() }

// namedToValues 把参数从 NamedValue 形态转成 legacy 接口的 []driver.Value，与标准库的
// namedValueToValue 逐步一致：legacy 接口没有放名字的位置，带名字的参数报错。
func namedToValues(args []driver.NamedValue) ([]driver.Value, error) {
	out := make([]driver.Value, len(args))
	for i, a := range args {
		if a.Name != "" {
			return nil, errors.New("sql: driver does not support the use of Named Parameters")
		}
		out[i] = a.Value
	}
	return out, nil
}

// valuesToNamed 把 legacy 接口的 []driver.Value 转成 NamedValue 形态
// （按位置补序号 1..n；与标准库内部回退路径一致）。
func valuesToNamed(args []driver.Value) []driver.NamedValue {
	if len(args) == 0 {
		return nil
	}
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Value: v, Ordinal: i + 1}
	}
	return out
}
