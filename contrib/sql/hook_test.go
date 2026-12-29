package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

// spy 是测试用中间件：记录进入 / 退出事件，把每次调用的入参、传给 next 的入参、next 的
// 返回记成快照；并可按需改写、拒绝、重试、往 ctx 塞值。
type spy struct {
	tag string

	log *eventLog // 共享事件日志（钉住跨中间件的嵌套顺序）；nil 则记在自己的 mu/events 里

	mu     sync.Mutex
	events []string
	calls  []spyCall

	rewrite func(query string, args []driver.NamedValue) (string, []driver.NamedValue) // 改写后再调 next
	deny    string                                                                     // query 含该子串：不调 next，返回 denyErr
	denyErr error
	retryAs string // next 报错时换这个 query 再调一次 next
	tagCtx  bool   // 往 ctx 塞值（键 ctxKey{}、值 = tag），断言 ctx 能传到内层与驱动
}

// eventLog 是可被多个 spy 共享的事件日志。
type eventLog struct {
	mu     sync.Mutex
	events []string
}

// spyCall 是中间件看到的这一次调用。
type spyCall struct {
	shape string              // prepare / query / exec / begin / commit / rollback
	in    string              // 中间件收到的 query
	out   string              // 传给 next 的 query
	args  []driver.NamedValue // 传给 next 的参数
	err   error               // next 返回的错误
	rows  int64               // exec：next 返回的影响行数
	ctxIn any                 // 进来时 ctx.Value(ctxKey{})
}

// around 是六个中间件共用的骨架：
// 记录进入 → 可选的拒绝 / 改写 / ctx → next（可选重试）→ 记录返回。
func around[T any](s *spy, ctx context.Context, shape, query string, args []driver.NamedValue, next func(context.Context, string, []driver.NamedValue) (T, error), rowsOf func(T) int64) (T, error) {
	s.enter(shape, query, ctx)
	if s.deny != "" && strings.Contains(query, s.deny) {
		var zero T
		s.exit(shape, query, args, s.denyErr, 0)
		return zero, s.denyErr
	}
	out := query
	if s.rewrite != nil {
		out, args = s.rewrite(query, args)
	}
	if s.tagCtx {
		ctx = context.WithValue(ctx, ctxKey{}, s.tag)
	}
	v, err := next(ctx, out, args)
	if err != nil && s.retryAs != "" {
		out = s.retryAs
		v, err = next(ctx, out, args)
	}
	s.exit(shape, out, args, err, rowsOf(v))
	return v, err
}

func (s *spy) Prepare(next PrepareFunc) PrepareFunc {
	return func(ctx context.Context, query string) (driver.Stmt, error) {
		return around(s, ctx, "prepare", query, nil, func(ctx context.Context, q string, _ []driver.NamedValue) (driver.Stmt, error) {
			return next(ctx, q)
		}, func(driver.Stmt) int64 { return 0 })
	}
}

func (s *spy) Query(next QueryFunc) QueryFunc {
	return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
		return around(s, ctx, "query", query, args, func(ctx context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
			return next(ctx, q, a)
		}, func(driver.Rows) int64 { return 0 })
	}
}

func (s *spy) Exec(next ExecFunc) ExecFunc {
	return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
		return around(s, ctx, "exec", query, args, func(ctx context.Context, q string, a []driver.NamedValue) (driver.Result, error) {
			return next(ctx, q, a)
		}, rowsOf)
	}
}

func (s *spy) BeginTx(next BeginTxFunc) BeginTxFunc {
	return func(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
		return around(s, ctx, "begin", "", nil, func(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Tx, error) {
			return next(ctx, opts)
		}, func(driver.Tx) int64 { return 0 })
	}
}

func (s *spy) Commit(next CommitFunc) CommitFunc {
	return func() error {
		_, err := around(s, context.Background(), "commit", "", nil, func(context.Context, string, []driver.NamedValue) (struct{}, error) {
			return struct{}{}, next()
		}, func(struct{}) int64 { return 0 })
		return err
	}
}

func (s *spy) Rollback(next RollbackFunc) RollbackFunc {
	return func() error {
		_, err := around(s, context.Background(), "rollback", "", nil, func(context.Context, string, []driver.NamedValue) (struct{}, error) {
			return struct{}{}, next()
		}, func(struct{}) int64 { return 0 })
		return err
	}
}

// hook 返回六种形状都拦的 Hook。
func (s *spy) hook() Hook {
	return s.only("prepare", "query", "exec", "begin", "commit", "rollback")
}

// only 返回只拦指定形状的 Hook（没填的形状原样透传）。
func (s *spy) only(shapes ...string) Hook {
	var h Hook
	if slices.Contains(shapes, "prepare") {
		h.Prepare = s.Prepare
	}
	if slices.Contains(shapes, "query") {
		h.Query = s.Query
	}
	if slices.Contains(shapes, "exec") {
		h.Exec = s.Exec
	}
	if slices.Contains(shapes, "begin") {
		h.BeginTx = s.BeginTx
	}
	if slices.Contains(shapes, "commit") {
		h.Commit = s.Commit
	}
	if slices.Contains(shapes, "rollback") {
		h.Rollback = s.Rollback
	}
	return h
}

func (s *spy) enter(shape, query string, ctx context.Context) {
	s.logEvent(s.tag + " " + shape + " >")
	s.mu.Lock()
	s.calls = append(s.calls, spyCall{shape: shape, in: query, out: query, ctxIn: ctx.Value(ctxKey{})})
	s.mu.Unlock()
}

func (s *spy) exit(shape, query string, args []driver.NamedValue, err error, rows int64) {
	s.logEvent(s.tag + " " + shape + " <")
	if len(args) == 0 {
		args = nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &s.calls[len(s.calls)-1]
	c.out, c.args, c.err, c.rows = query, args, err, rows
}

func (s *spy) logEvent(ev string) {
	if s.log != nil {
		s.log.mu.Lock()
		s.log.events = append(s.log.events, ev)
		s.log.mu.Unlock()
		return
	}
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
}

// snapshot 返回调用快照的副本。
func (s *spy) snapshot() []spyCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]spyCall, len(s.calls))
	for i, c := range s.calls {
		c.args = slices.Clone(c.args)
		out[i] = c
	}
	return out
}

// shapes 返回按序经过的调用形状。
func (s *spy) shapes() []string {
	var out []string
	for _, c := range s.snapshot() {
		out = append(out, c.shape)
	}
	return out
}

// eventCount 是记录的事件数。
func (s *spy) eventCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

// nv 按位置给值补序号（标准库传给驱动的形态）。
func nv(vals ...driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(vals))
	for i, v := range vals {
		out[i] = driver.NamedValue{Value: v, Ordinal: i + 1}
	}
	return out
}

// assertCalls 逐字段比对调用快照（只比对 want 里填了的字段；err 用 errors.Is）。
func assertCalls(t *testing.T, got, want []spyCall) {
	t.Helper()
	if !slices.Equal(gotShapes(got), gotShapes(want)) {
		t.Fatalf("shapes = %v, want %v\ncalls = %+v", gotShapes(got), gotShapes(want), got)
	}
	for i, w := range want {
		g := got[i]
		if (w.in != "" && g.in != w.in) || (w.out != "" && g.out != w.out) {
			t.Fatalf("call %d = in %q out %q, want in %q out %q", i, g.in, g.out, w.in, w.out)
		}
		if w.args != nil && !reflect.DeepEqual(g.args, w.args) {
			t.Fatalf("call %d (%s) args = %+v, want %+v", i, w.shape, g.args, w.args)
		}
		if g.rows != w.rows {
			t.Fatalf("call %d (%s) rows = %d, want %d", i, w.shape, g.rows, w.rows)
		}
		if !sameErr(g.err, w.err) {
			t.Fatalf("call %d (%s) err = %v, want %v", i, w.shape, g.err, w.err)
		}
	}
}

func gotShapes(calls []spyCall) []string {
	out := make([]string, len(calls))
	for i, c := range calls {
		out[i] = c.shape
	}
	return out
}

func sameErr(got, want error) bool {
	return (got == nil && want == nil) || (want != nil && errors.Is(got, want))
}

// exercise 依次走一遍全部数据面调用：查询、执行、预编译 + 语句查询 / 执行、
// 事务提交、事务回滚。
func exercise(t *testing.T, db *stdsql.DB) {
	t.Helper()
	ctx := context.Background()

	rows, err := db.QueryContext(ctx, "SELECT n", int64(7))
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()

	res, err := db.ExecContext(ctx, "UPDATE t SET x = 1")
	if err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 3 {
		t.Fatalf("RowsAffected = %d, want 3", n)
	}

	st, err := db.PrepareContext(ctx, "SELECT ?")
	if err != nil {
		t.Fatalf("PrepareContext: %v", err)
	}
	rows2, err := st.QueryContext(ctx, int64(9))
	if err != nil {
		t.Fatalf("Stmt.QueryContext: %v", err)
	}
	rows2.Close()
	res2, err := st.ExecContext(ctx, int64(19))
	if err != nil {
		t.Fatalf("Stmt.ExecContext: %v", err)
	}
	if n, _ := res2.RowsAffected(); n != 3 {
		t.Fatalf("Stmt RowsAffected = %d, want 3", n)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Stmt.Close: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx(readonly): %v", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
}

func TestOpenWithoutMiddlewareDoesNotWrap(t *testing.T) {
	// 没加钩子、或加的是零值 Hook（没填任何中间件）：返回的 DB 不经过包装层。
	cases := map[string][]Option{
		"no option": nil,
		"zero hook": {WithHook(Hook{})},
	}
	for name, opts := range cases {
		t.Run(name, func(t *testing.T) {
			db, core := newFakeDB(t, "full", "dsn", opts...)
			ctx := context.Background()

			rows, err := db.QueryContext(ctx, "SELECT 1", int64(7))
			if err != nil {
				t.Fatalf("QueryContext: %v", err)
			}
			rows.Close()

			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("Conn: %v", err)
			}
			var raw any
			if err := conn.Raw(func(rc any) error { raw = rc; return nil }); err != nil {
				t.Fatalf("Raw: %v", err)
			}
			if err := conn.Close(); err != nil {
				t.Fatalf("conn.Close: %v", err)
			}
			if _, wrapped := raw.(*hookConn); wrapped {
				t.Fatalf("unhooked Open should not wrap the driver conn, got %T", raw)
			}
			snap := core.snapshot()
			if len(snap.queries) != 1 || snap.queries[0].query != "SELECT 1" {
				t.Fatalf("driver saw %+v", snap.queries)
			}
			if len(snap.queries[0].args) != 1 || snap.queries[0].args[0] != int64(7) {
				t.Fatalf("driver args = %+v", snap.queries[0].args)
			}
		})
	}
}

func TestMiddlewareSeesEveryDataPlaneCall(t *testing.T) {
	// 六种调用形状都经过中间件：中间件看到的入参与返回就是驱动收到与返回的，
	// 且原样到达驱动层（full = 全接口驱动；plain = 最常见的现代驱动形态）。
	for _, mode := range []string{"full", "plain"} {
		t.Run(mode, func(t *testing.T) {
			s := &spy{tag: mode}
			db, core := newFakeDB(t, mode, "dsn", WithHook(s.hook()))
			exercise(t, db)

			assertCalls(t, s.snapshot(), []spyCall{
				{shape: "query", in: "SELECT n", out: "SELECT n", args: nv(int64(7))},
				{shape: "exec", in: "UPDATE t SET x = 1", out: "UPDATE t SET x = 1", rows: 3},
				{shape: "prepare", in: "SELECT ?", out: "SELECT ?"},
				{shape: "query", in: "SELECT ?", out: "SELECT ?", args: nv(int64(9))},
				{shape: "exec", in: "SELECT ?", out: "SELECT ?", args: nv(int64(19)), rows: 3},
				{shape: "begin"},
				{shape: "commit"},
				{shape: "begin"},
				{shape: "rollback"},
			})

			snap := core.snapshot()
			if len(snap.queries) != 2 || snap.queries[0].query != "SELECT n" || snap.queries[0].args[0] != int64(7) ||
				snap.queries[1].query != "SELECT ?" || snap.queries[1].args[0] != int64(9) {
				t.Fatalf("driver query records = %+v", snap.queries)
			}
			if len(snap.execs) != 2 || snap.execs[1].query != "SELECT ?" || snap.execs[1].args[0] != int64(19) {
				t.Fatalf("driver exec records = %+v", snap.execs)
			}
			if len(snap.prepares) != 1 || snap.prepares[0] != "SELECT ?" {
				t.Fatalf("driver prepares = %+v", snap.prepares)
			}
			if snap.begins != 2 || snap.commits != 1 || snap.rollbacks != 1 {
				t.Fatalf("tx counters = %+v", snap)
			}
		})
	}
}

func TestMiddlewareNestsFirstOutermost(t *testing.T) {
	// 先传入者最外层：两个中间件往同一份事件日志里写，钉住嵌套顺序。
	shared := &eventLog{}
	a := &spy{tag: "a", log: shared}
	b := &spy{tag: "b", log: shared}
	db, _ := newFakeDB(t, "full", "dsn", WithHook(a.hook(), b.hook()))
	rows, err := db.QueryContext(context.Background(), "SELECT 1")
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()

	shared.mu.Lock()
	defer shared.mu.Unlock()
	want := []string{"a query >", "b query >", "b query <", "a query <"}
	if !slices.Equal(shared.events, want) {
		t.Fatalf("events = %v, want %v", shared.events, want)
	}
}

func TestMiddlewareCanDeny(t *testing.T) {
	// 内层拒绝：不调 next，驱动看不到这次调用；拒绝错误就是 next 的返回，外层中间件与
	// 调用方拿到的都是它。
	deny := errors.New("not allowed")
	outer := &spy{tag: "outer"}
	inner := &spy{tag: "inner", deny: "secret", denyErr: deny}
	db, core := newFakeDB(t, "full", "dsn", WithHook(outer.hook(), inner.hook()))
	ctx := context.Background()

	if _, err := db.QueryContext(ctx, "SELECT secret"); !errors.Is(err, deny) {
		t.Fatalf("QueryContext err = %v, want deny error", err)
	}
	if n := len(core.snapshot().queries); n != 0 {
		t.Fatalf("driver must not see the denied query, got %d queries", n)
	}
	want := []spyCall{{shape: "query", in: "SELECT secret", out: "SELECT secret", err: deny}}
	assertCalls(t, inner.snapshot(), want)
	assertCalls(t, outer.snapshot(), want)

	// 不含要拒绝的子串的调用照常放行。
	rows, err := db.QueryContext(ctx, "SELECT public")
	if err != nil {
		t.Fatalf("QueryContext(public): %v", err)
	}
	rows.Close()
	if calls := inner.snapshot(); len(calls) != 2 || calls[1].err != nil {
		t.Fatalf("inner calls = %+v, want the second call to pass", calls)
	}
}

func TestMiddlewareCanRewrite(t *testing.T) {
	ctx := context.Background()

	t.Run("直接调用", func(t *testing.T) {
		// 改写后的 query / args 就是驱动收到的。
		s := &spy{tag: "r", rewrite: func(query string, args []driver.NamedValue) (string, []driver.NamedValue) {
			return "/* hooked */ " + query, append(slices.Clone(args), driver.NamedValue{Ordinal: len(args) + 1, Value: "injected"})
		}}
		db, core := newFakeDB(t, "full", "dsn", WithHook(s.only("query", "exec")))
		rows, err := db.QueryContext(ctx, "SELECT 1", int64(7))
		if err != nil {
			t.Fatalf("QueryContext: %v", err)
		}
		rows.Close()
		if _, err := db.ExecContext(ctx, "UPDATE t"); err != nil {
			t.Fatalf("ExecContext: %v", err)
		}

		snap := core.snapshot()
		if len(snap.queries) != 1 || snap.queries[0].query != "/* hooked */ SELECT 1" {
			t.Fatalf("driver query = %+v, want the rewritten one", snap.queries)
		}
		if got := snap.queries[0].args; !reflect.DeepEqual(got, []driver.Value{int64(7), "injected"}) {
			t.Fatalf("driver query args = %#v, want [7 injected]", got)
		}
		if len(snap.execs) != 1 || snap.execs[0].query != "/* hooked */ UPDATE t" ||
			!reflect.DeepEqual(snap.execs[0].args, []driver.Value{"injected"}) {
			t.Fatalf("driver exec = %+v, want the rewritten one", snap.execs)
		}
	})

	t.Run("预编译", func(t *testing.T) {
		// Prepare 中间件的改写对驱动生效：驱动按改写后的文本预编译。
		s := &spy{tag: "r", rewrite: func(query string, _ []driver.NamedValue) (string, []driver.NamedValue) {
			return "/* hooked */ " + query, nil
		}}
		db, core := newFakeDB(t, "full", "dsn", WithHook(s.only("prepare")))
		st, err := db.PrepareContext(ctx, "SELECT ?")
		if err != nil {
			t.Fatalf("PrepareContext: %v", err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("Stmt.Close: %v", err)
		}
		if got := core.snapshot().prepares; !reflect.DeepEqual(got, []string{"/* hooked */ SELECT ?"}) {
			t.Fatalf("driver prepares = %v, want the rewritten one", got)
		}
	})

	t.Run("经预编译语句执行", func(t *testing.T) {
		// 语句已按预编译时的文本绑定：执行时中间件拿到的 query 是应用传入的原文，改它对
		// 驱动不生效（要改写只能在 Prepare 里做）；args 的改写照常生效。
		s := &spy{tag: "r", rewrite: func(query string, args []driver.NamedValue) (string, []driver.NamedValue) {
			a := slices.Clone(args)
			a[0] = driver.NamedValue{Ordinal: 1, Value: "masked"}
			return "/* hooked */ " + query, a
		}}
		db, core := newFakeDB(t, "full", "dsn", WithHook(s.only("query", "exec")))
		st, err := db.PrepareContext(ctx, "SELECT ?")
		if err != nil {
			t.Fatalf("PrepareContext: %v", err)
		}
		rows, err := st.QueryContext(ctx, int64(9))
		if err != nil {
			t.Fatalf("Stmt.QueryContext: %v", err)
		}
		rows.Close()
		if _, err := st.ExecContext(ctx, int64(19)); err != nil {
			t.Fatalf("Stmt.ExecContext: %v", err)
		}

		assertCalls(t, s.snapshot(), []spyCall{
			{shape: "query", in: "SELECT ?", out: "/* hooked */ SELECT ?", args: nv("masked")},
			{shape: "exec", in: "SELECT ?", out: "/* hooked */ SELECT ?", args: nv("masked"), rows: 3},
		})
		snap := core.snapshot()
		if snap.queries[0].query != "SELECT ?" || !reflect.DeepEqual(snap.queries[0].args, []driver.Value{"masked"}) {
			t.Fatalf("driver stmt query = %+v, want the prepared text with rewritten args", snap.queries[0])
		}
		if snap.execs[0].query != "SELECT ?" || !reflect.DeepEqual(snap.execs[0].args, []driver.Value{"masked"}) {
			t.Fatalf("driver stmt exec = %+v, want the prepared text with rewritten args", snap.execs[0])
		}
	})
}

func TestMiddlewareCanRetry(t *testing.T) {
	// 驱动对含 "boom" 的查询报错。中间件在 next 失败后换一条 query 再调一次：驱动被调
	// 两次，调用方拿到成功。只观察、不能重复调用形态做不到这件事。
	s := &spy{tag: "retry", retryAs: "SELECT recovered"}
	db, core := newFakeDB(t, "full", "dsn", WithHook(s.only("query")))

	rows, err := db.QueryContext(context.Background(), "SELECT boom")
	if err != nil {
		t.Fatalf("QueryContext after retry err = %v, want nil", err)
	}
	rows.Close()

	var got []string
	for _, q := range core.snapshot().queries {
		got = append(got, q.query)
	}
	if want := []string{"SELECT boom", "SELECT recovered"}; !slices.Equal(got, want) {
		t.Fatalf("driver queries = %v, want %v", got, want)
	}
	assertCalls(t, s.snapshot(), []spyCall{{shape: "query", in: "SELECT boom", out: "SELECT recovered"}})
}

// closeCountingRows / commitCountingTx 是中间件自己包的结果对象。
type closeCountingRows struct {
	driver.Rows
	closed *int
}

func (r closeCountingRows) Close() error {
	*r.closed++
	return r.Rows.Close()
}

type commitCountingTx struct {
	driver.Tx
	commits *int
}

func (t commitCountingTx) Commit() error {
	*t.commits++
	return t.Tx.Commit()
}

func TestMiddlewareCanShapeResults(t *testing.T) {
	ctx := context.Background()

	t.Run("包 driver.Rows：跟到结果集关闭", func(t *testing.T) {
		var closed int
		db, _ := newFakeDB(t, "full", "dsn", WithHook(Hook{Query: func(next QueryFunc) QueryFunc {
			return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
				rows, err := next(ctx, query, args)
				if err != nil {
					return nil, err
				}
				return closeCountingRows{Rows: rows, closed: &closed}, nil
			}
		}}))
		rows, err := db.QueryContext(ctx, "SELECT 1")
		if err != nil {
			t.Fatalf("QueryContext: %v", err)
		}
		if !rows.Next() {
			t.Fatalf("rows.Next: %v", rows.Err())
		}
		var n int
		if err := rows.Scan(&n); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if closed != 0 {
			t.Fatalf("rows.Close called before the caller closes: %d", closed)
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("rows.Close: %v", err)
		}
		if closed != 1 {
			t.Fatalf("rows.Close count = %d, want 1", closed)
		}
	})

	t.Run("包 driver.Tx：提交仍然穿过 Commit 中间件", func(t *testing.T) {
		var seen int
		db, core := newFakeDB(t, "full", "dsn", WithHook(Hook{
			BeginTx: func(next BeginTxFunc) BeginTxFunc {
				return func(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
					tx, err := next(ctx, opts)
					if err != nil {
						return nil, err
					}
					return commitCountingTx{Tx: tx, commits: &seen}, nil
				}
			},
			Commit: func(next CommitFunc) CommitFunc {
				return func() error {
					seen += 10
					return next()
				}
			},
		}))
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if seen != 11 {
			t.Fatalf("seen = %d, want 11 (10 from the Commit middleware + 1 from the wrapped tx)", seen)
		}
		if snap := core.snapshot(); snap.begins != 1 || snap.commits != 1 {
			t.Fatalf("tx counters = %+v", snap)
		}
	})

	t.Run("替身结果：不调 next", func(t *testing.T) {
		db, core := newFakeDB(t, "full", "dsn", WithHook(Hook{Query: func(QueryFunc) QueryFunc {
			return func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
				return &fakeRows{cols: []string{"n"}, data: [][]driver.Value{{int64(42)}}}, nil
			}
		}}))
		var n int
		if err := db.QueryRowContext(ctx, "SELECT cached").Scan(&n); err != nil {
			t.Fatalf("QueryRowContext: %v", err)
		}
		if n != 42 {
			t.Fatalf("n = %d, want 42", n)
		}
		if got := len(core.snapshot().queries); got != 0 {
			t.Fatalf("driver saw %d queries, want 0", got)
		}
	})
}

func TestMiddlewareContextFlows(t *testing.T) {
	// 中间件传给 next 的 ctx 就是内层与驱动收到的 ctx：沿链向内传（返回值走函数返回值，
	// 不随 ctx 往外走），所以最内层塞的值才是驱动看到的。
	outer := &spy{tag: "outer", tagCtx: true}
	inner := &spy{tag: "inner", tagCtx: true}
	db, core := newFakeDB(t, "full", "dsn", WithHook(outer.hook(), inner.hook()))
	rows, err := db.QueryContext(context.Background(), "SELECT 1")
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()

	if got := core.snapshot().ctxVals; !reflect.DeepEqual(got, []any{"inner"}) {
		t.Fatalf("driver ctx values = %v, want the innermost tag", got)
	}
	oc, ic := outer.snapshot()[0], inner.snapshot()[0]
	if oc.ctxIn != nil || ic.ctxIn != "outer" {
		t.Fatalf("ctx seen by outer = %v, inner = %v; want outer to see none and inner to see the outer tag", oc.ctxIn, ic.ctxIn)
	}
}

func TestPoolPlanePassthrough(t *testing.T) {
	// 池管理面（Ping / IsValid / ResetSession）透传到底层，中间件始终不被打扰。
	s := &spy{tag: "x"}
	db, core := newFakeDB(t, "full", "dsn", WithHook(s.hook()))
	ctx := context.Background()

	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("PingContext: %v", err)
	}

	// Raw 暴露的连接是包装层（hookConn），其池管理面接口全部透传。
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	var raw any
	if err := conn.Raw(func(rc any) error { raw = rc; return nil }); err != nil {
		t.Fatalf("Raw: %v", err)
	}
	pc, ok := raw.(*hookConn)
	if !ok {
		t.Fatalf("raw conn type = %T, want *hookConn", raw)
	}
	var _ driver.Pinger = pc // hookConn 必须实现 Pinger（透传接口），编译期保证
	if err := pc.Ping(ctx); err != nil {
		t.Fatalf("hookConn.Ping: %v", err)
	}
	if !pc.IsValid() {
		t.Fatal("hookConn.IsValid = false, want true")
	}
	if err := pc.ResetSession(ctx); err != nil {
		t.Fatalf("hookConn.ResetSession: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}

	snap := core.snapshot()
	// Ping 只在显式调用时发生（== 2：一次 PingContext + 一次直调）；IsValid / ResetSession
	// 除直调外还可能被标准库连接池在归还连接时调用（经包装层透传到底层——这正是透传正确），
	// 所以用 >= 断言，中间件事件数为 0 才是要钉住的行为。
	if snap.pings != 2 {
		t.Fatalf("pings = %d, want 2", snap.pings)
	}
	if snap.valids < 1 || snap.resets < 1 {
		t.Fatalf("pool-plane counters = valids:%d resets:%d (want >= 1 each)", snap.valids, snap.resets)
	}
	if n := s.eventCount(); n != 0 {
		t.Fatalf("pool plane must not reach middleware, got %d events", n)
	}
}

func TestLegacyDriverConversions(t *testing.T) {
	// legacy 驱动：带 ctx 的调用经包装层转成 legacy 接口（参数 NamedValue ↔ Value 互转），
	// 事务走 legacy Begin。中间件看到的始终是 NamedValue 形态。
	s := &spy{tag: "legacy"}
	db, core := newFakeDB(t, "legacy", "dsn", WithHook(s.hook()))
	ctx := context.Background()

	rows, err := db.QueryContext(ctx, "SELECT 2", int64(5))
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()
	res, err := db.ExecContext(ctx, "UPDATE t", int64(1))
	if err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 3 {
		t.Fatalf("RowsAffected = %d, want 3", n)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	assertCalls(t, s.snapshot(), []spyCall{
		{shape: "query", in: "SELECT 2", out: "SELECT 2", args: nv(int64(5))},
		{shape: "exec", in: "UPDATE t", out: "UPDATE t", args: nv(int64(1)), rows: 3},
		{shape: "begin"},
		{shape: "commit"},
	})
	snap := core.snapshot()
	if len(snap.queries) != 1 || snap.queries[0].query != "SELECT 2" || snap.queries[0].args[0] != int64(5) {
		t.Fatalf("legacy driver query record = %+v", snap.queries)
	}
	if len(snap.execs) != 1 || snap.execs[0].args[0] != int64(1) {
		t.Fatalf("legacy driver exec record = %+v", snap.execs)
	}
	if snap.begins != 1 || snap.commits != 1 {
		t.Fatalf("legacy tx counters = %+v", snap)
	}
}

func TestBareDriverPrepareFallback(t *testing.T) {
	// 无 Queryer / Execer 的驱动：直接调用退回 Prepare 路径（ErrSkip 语义）。合成的 ErrSkip
	// 不是驱动调用，不经过中间件——中间件看到的是 prepare + 语句执行两条。
	s := &spy{tag: "bare"}
	db, core := newFakeDB(t, "bare", "dsn", WithHook(s.hook()))
	ctx := context.Background()

	rows, err := db.QueryContext(ctx, "SELECT 3", int64(1))
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()
	res, err := db.ExecContext(ctx, "UPDATE bare", int64(2))
	if err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 3 {
		t.Fatalf("RowsAffected = %d, want 3", n)
	}

	assertCalls(t, s.snapshot(), []spyCall{
		{shape: "prepare", in: "SELECT 3", out: "SELECT 3"},
		{shape: "query", in: "SELECT 3", out: "SELECT 3", args: nv(int64(1))},
		{shape: "prepare", in: "UPDATE bare", out: "UPDATE bare"},
		{shape: "exec", in: "UPDATE bare", out: "UPDATE bare", args: nv(int64(2)), rows: 3},
	})
	if got := core.snapshot().prepares; !reflect.DeepEqual(got, []string{"SELECT 3", "UPDATE bare"}) {
		t.Fatalf("bare prepares = %v", got)
	}
}

func TestOnlyFilledShapesRun(t *testing.T) {
	// Hook 是零值可用的：只填了的形状被拦，其余调用原样到达驱动。
	s := &spy{tag: "partial"}
	db, core := newFakeDB(t, "full", "dsn", WithHook(s.only("exec", "commit")))
	exercise(t, db)

	if got, want := s.shapes(), []string{"exec", "exec", "commit"}; !slices.Equal(got, want) {
		t.Fatalf("shapes = %v, want %v (statement exec is the Exec shape too)", got, want)
	}
	snap := core.snapshot()
	if len(snap.queries) != 2 || len(snap.execs) != 2 || len(snap.prepares) != 1 ||
		snap.begins != 2 || snap.commits != 1 || snap.rollbacks != 1 {
		t.Fatalf("driver must still see every call, got %+v", snap)
	}

	// 只管提交：事务照样被包（提交要经过中间件），开启与回滚不拦。
	c := &spy{tag: "commit-only"}
	db2, core2 := newFakeDB(t, "full", "dsn", WithHook(c.only("commit")))
	tx, err := db2.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	tx2, err := db2.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if got := c.shapes(); !reflect.DeepEqual(got, []string{"commit"}) {
		t.Fatalf("shapes = %v, want [commit]", got)
	}
	if snap := core2.snapshot(); snap.begins != 2 || snap.commits != 1 || snap.rollbacks != 1 {
		t.Fatalf("tx counters = %+v", snap)
	}
}

func TestLegacyEntryPointsRunMiddleware(t *testing.T) {
	// 标准库见带 ctx 的接口就不会走 legacy 入口，但叠加在包装层外面的调用方可能调它们：
	// legacy 入口走同一条链（ctx 为 context.Background()）。
	s := &spy{tag: "legacy"}
	db, core := newFakeDB(t, "full", "dsn", WithHook(s.hook()))
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	var raw driver.Conn
	if err := conn.Raw(func(rc any) error { raw = rc.(driver.Conn); return nil }); err != nil {
		t.Fatalf("Raw: %v", err)
	}

	st, err := raw.Prepare("SELECT legacy")
	if err != nil {
		t.Fatalf("legacy Prepare: %v", err)
	}
	if _, err := raw.(driver.Queryer).Query("SELECT legacy", []driver.Value{int64(1)}); err != nil {
		t.Fatalf("legacy Query: %v", err)
	}
	if _, err := raw.(driver.Execer).Exec("UPDATE legacy", nil); err != nil {
		t.Fatalf("legacy Exec: %v", err)
	}
	tx, err := raw.Begin()
	if err != nil {
		t.Fatalf("legacy Begin: %v", err)
	}
	if _, err := st.Query([]driver.Value{int64(2)}); err != nil {
		t.Fatalf("legacy Stmt.Query: %v", err)
	}
	if _, err := st.Exec([]driver.Value{int64(3)}); err != nil {
		t.Fatalf("legacy Stmt.Exec: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("legacy tx.Commit: %v", err)
	}

	assertCalls(t, s.snapshot(), []spyCall{
		{shape: "prepare", in: "SELECT legacy", out: "SELECT legacy"},
		{shape: "query", in: "SELECT legacy", out: "SELECT legacy", args: nv(int64(1))},
		{shape: "exec", in: "UPDATE legacy", out: "UPDATE legacy", rows: 3},
		{shape: "begin"},
		{shape: "query", in: "SELECT legacy", out: "SELECT legacy", args: nv(int64(2))},
		{shape: "exec", in: "SELECT legacy", out: "SELECT legacy", args: nv(int64(3)), rows: 3},
		{shape: "commit"},
	})
	snap := core.snapshot()
	if len(snap.queries) != 2 || len(snap.execs) != 2 || len(snap.prepares) != 1 ||
		snap.begins != 1 || snap.commits != 1 {
		t.Fatalf("driver records = %+v", snap)
	}
}

func TestNamedValueCheckerStaysVisible(t *testing.T) {
	// 驱动的 NamedValueChecker 放行标准库默认转换器不认的参数类型（pgx 的数组就是这么
	// 过的）。标准库看不到驱动的这个接口，参数就传不进去——加了中间件也一样得能传。
	s := &spy{tag: "n"}
	db, core := newFakeDB(t, "full", "dsn", WithHook(s.hook()))
	ctx := context.Background()

	// 直接调用：标准库看连接的 checker。
	rows, err := db.QueryContext(ctx, "SELECT 1", []string{"a", "b"})
	if err != nil {
		t.Fatalf("QueryContext(custom arg): %v", err)
	}
	rows.Close()

	// 预编译语句：标准库先看语句的 checker、再看连接的。
	st, err := db.PrepareContext(ctx, "SELECT ?")
	if err != nil {
		t.Fatalf("PrepareContext: %v", err)
	}
	rows2, err := st.QueryContext(ctx, map[string]int{"k": 1})
	if err != nil {
		t.Fatalf("Stmt.QueryContext(custom arg): %v", err)
	}
	rows2.Close()

	snap := core.snapshot()
	if len(snap.queries) != 2 {
		t.Fatalf("driver queries = %+v", snap.queries)
	}
	if got := snap.queries[0].args[0]; !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("direct call: driver arg = %#v, want the custom type untouched", got)
	}
	if got := snap.queries[1].args[0]; !reflect.DeepEqual(got, map[string]int{"k": 1}) {
		t.Fatalf("prepared call: driver arg = %#v, want the custom type untouched", got)
	}
	if snap.checks != 1 || snap.stmtChecks != 1 {
		t.Fatalf("checker calls = conn:%d stmt:%d, want conn:1 (direct) stmt:1 (prepared)",
			snap.checks, snap.stmtChecks)
	}
}

func TestArgumentsConvertAsUnwrapped(t *testing.T) {
	// plain 形态（没有 NamedValueChecker、没有 ColumnConverter、NumInput = 1）：参数由标准库
	// 默认转换器处理，有没有中间件结果都得一样。包装层最容易在这里出两个问题，都钉在这里：
	//   - 无条件实现 ColumnConverter、底层没有时返回 nil：标准库拿 nil 当转换器调用，
	//     预编译语句一带参执行就 panic（NumInput = -1 的假驱动走不到这一步，所以这里得是 1）；
	//   - 不透传连接的 NamedValueChecker：标准库看不到驱动的校验入口（上一个测试）。
	for _, hooked := range []bool{false, true} {
		var opts []Option
		if hooked {
			opts = append(opts, WithHook((&spy{tag: "c"}).hook()))
		}
		db, core := newFakeDB(t, "plain", "dsn", opts...)
		ctx := context.Background()

		rows, err := db.QueryContext(ctx, "SELECT ?", 7) // int：由默认转换器转成 int64
		if err != nil {
			t.Fatalf("hooked=%v QueryContext: %v", hooked, err)
		}
		rows.Close()
		st, err := db.PrepareContext(ctx, "SELECT ?")
		if err != nil {
			t.Fatalf("hooked=%v PrepareContext: %v", hooked, err)
		}
		rows2, err := st.QueryContext(ctx, 8)
		if err != nil {
			t.Fatalf("hooked=%v Stmt.QueryContext: %v", hooked, err)
		}
		rows2.Close()
		if _, err := st.ExecContext(ctx, 9); err != nil {
			t.Fatalf("hooked=%v Stmt.ExecContext: %v", hooked, err)
		}

		snap := core.snapshot()
		if len(snap.queries) != 2 || snap.queries[0].args[0] != int64(7) || snap.queries[1].args[0] != int64(8) {
			t.Fatalf("hooked=%v driver queries = %+v, want int64 args", hooked, snap.queries)
		}
		if len(snap.execs) != 1 || snap.execs[0].args[0] != int64(9) {
			t.Fatalf("hooked=%v driver execs = %+v, want int64 arg", hooked, snap.execs)
		}
	}
}

// closableConnector 是实现了 io.Closer 的连接器。
type closableConnector struct {
	driver.Connector
	closed int
}

func (c *closableConnector) Close() error {
	c.closed++
	return nil
}

func TestConnectorClosePassthrough(t *testing.T) {
	// database/sql 关闭 *sql.DB 时会调连接器的 Close（连接器实现了 io.Closer 才调）：
	// 包装层得把它接住，否则底层连接器永远收不到。
	base := &closableConnector{Connector: &fakeConnector{core: &connCore{}}}
	db := stdsql.OpenDB(WrapConnector(base, (&spy{tag: "c"}).hook()))
	if err := db.PingContext(context.Background()); err != nil {
		t.Fatalf("PingContext: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	if base.closed != 1 {
		t.Fatalf("base connector Close count = %d, want 1", base.closed)
	}
}

// legacyFallbackOps 是 TestLegacyFallbackMatchesUnwrapped 跑的那串调用：只有 legacy 接口的
// 驱动才有的三条规矩（不支持的事务选项、带名字的参数、已结束的 ctx）。
// 返回每个调用的错误文本，驱动层的记录由调用方从 core 取。
//
// 全部调用走一条已持有的连接（*sql.Conn）：池发连接前就会拒绝已结束的 ctx，
// 只有持有的连接、预编译语句上的调用才真会把 ctx 送到回退这一步。
func legacyFallbackOps(db *stdsql.DB) []string {
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		return []string{"Conn: " + err.Error()}
	}
	defer conn.Close()
	canceled, cancel := context.WithCancel(ctx)
	cancel()

	var errs []string
	collect := func(err error) {
		if err != nil {
			errs = append(errs, err.Error())
		} else {
			errs = append(errs, "<nil>")
		}
	}
	// 意外开成功的事务立即回滚，否则连接被它占着、后面的调用会一直等。
	beginTx := func(ctx context.Context, opts *stdsql.TxOptions) {
		tx, err := conn.BeginTx(ctx, opts)
		if err == nil {
			_ = tx.Rollback()
		}
		collect(err)
	}
	beginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
	beginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSerializable})
	// 意外成功的查询立即关掉（没关的结果集占着连接）。
	query := func(ctx context.Context, q string, args ...any) {
		rows, err := conn.QueryContext(ctx, q, args...)
		if err == nil {
			_ = rows.Close()
		}
		collect(err)
	}
	_, err = conn.ExecContext(ctx, "UPDATE t", stdsql.Named("x", 1))
	collect(err)
	query(ctx, "SELECT :x", stdsql.Named("x", 1))
	query(canceled, "SELECT 1", 1)
	_, err = conn.ExecContext(canceled, "UPDATE t", 1)
	collect(err)
	_, err = conn.PrepareContext(canceled, "SELECT ?")
	collect(err)
	beginTx(canceled, nil)

	// 预编译语句上的调用（语句自己持有连接）。
	st, err := conn.PrepareContext(ctx, "SELECT ?")
	if err != nil {
		return append(errs, "Prepare: "+err.Error())
	}
	if rows, err := st.QueryContext(canceled, 1); err == nil {
		_ = rows.Close()
		collect(nil)
	} else {
		collect(err)
	}
	_, err = st.ExecContext(canceled, 1)
	collect(err)
	_ = st.Close()
	return errs
}

func TestLegacyFallbackMatchesUnwrapped(t *testing.T) {
	// 只有 legacy 接口的驱动：带 ctx 的调用由包装层回退。标准库自己的回退有三条规矩
	// （database/sql/ctxutil.go），包装层替标准库做了回退，就得一条不少地带过来——
	// 有没有中间件，调用方拿到的错误与驱动看到的调用必须完全一样。
	//
	// 注意有的检查在标准库里是"先调驱动、再补查 ctx"
	// （legacy Prepare：驱动会看到一次随即被关闭的预编译）。
	// 这里比的是与不包装时一致，不是"驱动一次都没被碰到"。
	// 一次随即被关闭 / 回滚的调用）。这里比的是与不包装时一致，不是"驱动一次都没被碰到"。
	for _, mode := range []string{"legacy", "bare"} {
		t.Run(mode, func(t *testing.T) {
			db, core := newFakeDB(t, mode, "dsn")
			wantErrs := legacyFallbackOps(db)
			wantSnap := core.snapshot()

			for i, want := range []string{
				"sql: driver does not support read-only transactions",
				"sql: driver does not support non-default isolation level",
				"sql: driver does not support the use of Named Parameters",
				"sql: driver does not support the use of Named Parameters",
				"context canceled",
				"context canceled",
				"context canceled",
				"context canceled",
				"context canceled", // 语句查询
				"context canceled", // 语句执行
			} {
				if !strings.Contains(wantErrs[i], want) {
					t.Fatalf("unwrapped op %d err = %q, want containing %q", i, wantErrs[i], want)
				}
			}

			hdb, hcore := newFakeDB(t, mode, "dsn", WithHook((&spy{tag: "f"}).hook()))
			gotErrs := legacyFallbackOps(hdb)
			if !slices.Equal(gotErrs, wantErrs) {
				t.Fatalf("errors differ from unwrapped:\n hooked:   %v\n unhooked: %v", gotErrs, wantErrs)
			}
			if got := hcore.snapshot(); !reflect.DeepEqual(got, wantSnap) {
				t.Fatalf("driver records differ from unwrapped:\n hooked:   %+v\n unhooked: %+v", got, wantSnap)
			}
		})
	}
}

func TestColumnConverterStaysVisible(t *testing.T) {
	// 语句自带 driver.ColumnConverter（这里把参数一律转成字符串）。它不能像
	// NamedValueChecker 那样无条件透传——底层没有时标准库会拿 nil 转换器去用
	// （TestArgumentsConvertAsUnwrapped 钉的就是这个 panic）——所以包装层只在底层有时才
	// 露出这个接口。有没有中间件，驱动收到的都得是转换后的值。
	for _, hooked := range []bool{false, true} {
		var opts []Option
		if hooked {
			opts = append(opts, WithHook((&spy{tag: "c"}).hook()))
		}
		db, core := newFakeDB(t, "conv", "dsn", opts...)
		ctx := context.Background()

		st, err := db.PrepareContext(ctx, "SELECT ?")
		if err != nil {
			t.Fatalf("hooked=%v PrepareContext: %v", hooked, err)
		}
		rows, err := st.QueryContext(ctx, 7)
		if err != nil {
			t.Fatalf("hooked=%v Stmt.QueryContext: %v", hooked, err)
		}
		rows.Close()
		if _, err := st.ExecContext(ctx, 8); err != nil {
			t.Fatalf("hooked=%v Stmt.ExecContext: %v", hooked, err)
		}

		snap := core.snapshot()
		if len(snap.queries) != 1 || snap.queries[0].args[0] != "7" {
			t.Fatalf("hooked=%v driver query args = %+v, want the converted string", hooked, snap.queries)
		}
		if len(snap.execs) != 1 || snap.execs[0].args[0] != "8" {
			t.Fatalf("hooked=%v driver exec args = %+v, want the converted string", hooked, snap.execs)
		}
	}
}

func TestDriverConnUnwraps(t *testing.T) {
	// (*sql.Conn).Raw 交给回调的是包装连接：DriverConn 把它拆开，调用方才能对驱动自己的
	// 连接类型做断言（pgx 用户拿 *pgx.Conn 的做法）。没装中间件时 Raw 给的就是驱动连接，
	// DriverConn 原样返回。
	ctx := context.Background()
	rawOf := func(t *testing.T, db *stdsql.DB) driver.Conn {
		t.Helper()
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("Conn: %v", err)
		}
		defer conn.Close()
		var raw driver.Conn
		if err := conn.Raw(func(dc any) error { raw = dc.(driver.Conn); return nil }); err != nil {
			t.Fatalf("Raw: %v", err)
		}
		return raw
	}

	plain, _ := newFakeDB(t, "full", "dsn")
	if raw := rawOf(t, plain); DriverConn(raw) != raw {
		t.Fatalf("DriverConn(driver conn) = %T, want the same conn", DriverConn(raw))
	}

	db, _ := newFakeDB(t, "full", "dsn", WithHook((&spy{tag: "u"}).hook()))
	raw := rawOf(t, db)
	if _, wrapped := raw.(*hookConn); !wrapped {
		t.Fatalf("hooked Raw conn type = %T, want the wrapper", raw)
	}
	if got := DriverConn(raw); got == raw {
		t.Fatal("DriverConn did not unwrap the hooked conn")
	} else if _, ok := got.(*fullFakeConn); !ok {
		t.Fatalf("DriverConn(hooked conn) = %T, want the driver conn", got)
	}
	if DriverConn(nil) != nil {
		t.Fatal("DriverConn(nil) must stay nil")
	}
}
