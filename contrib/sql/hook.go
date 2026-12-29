package sql

import (
	"context"
	"database/sql/driver"
	"slices"
)

// 驱动层的数据面一共六种调用形状。每种形状一对类型，与 messaging 的 PublishFunc /
// PublishMiddleware 同构：
//
//   - XFunc：链末端的调用形态，签名就是标准库调驱动用的那个接口方法——
//     ConnPrepareContext.PrepareContext、ConnBeginTx.BeginTx、QueryerContext.QueryContext、
//     ExecerContext.ExecContext；提交 / 回滚不带 ctx（driver.Tx 就没有）。
//   - XMiddleware：func(next XFunc) XFunc，包装这条链（net/http 风格，先声明的在最外层）。
//
// 经预编译语句的查询 / 执行不另设形状：与直接调用同形，query 位置带的是语句文本。
//
// 中间件拿到 next 之后怎么调由它自己定：改完入参再调、不调直接返回、调多次、处理或
// 替换 next 的返回值——都是普通的函数调用，没有额外的相位与约定。

// QueryFunc 是查询链末端的调用形态。直接查询与经预编译语句的查询同形（后者带的是
// 语句文本，见 Hook）。
type QueryFunc func(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error)

// QueryMiddleware 包装查询链。
type QueryMiddleware func(next QueryFunc) QueryFunc

// ExecFunc 是执行链末端的调用形态。直接执行与经预编译语句的执行同形。
type ExecFunc func(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error)

// ExecMiddleware 包装执行链。
type ExecMiddleware func(next ExecFunc) ExecFunc

// PrepareFunc 是预编译链末端的调用形态。
type PrepareFunc func(ctx context.Context, query string) (driver.Stmt, error)

// PrepareMiddleware 包装预编译链。
type PrepareMiddleware func(next PrepareFunc) PrepareFunc

// BeginTxFunc 是开启事务链末端的调用形态。
type BeginTxFunc func(ctx context.Context, opts driver.TxOptions) (driver.Tx, error)

// BeginTxMiddleware 包装开启事务链。
type BeginTxMiddleware func(next BeginTxFunc) BeginTxFunc

// CommitFunc 是提交链末端的调用形态。driver.Tx 的 Commit 不带 ctx，这里也不带。
type CommitFunc func() error

// CommitMiddleware 包装提交链。
type CommitMiddleware func(next CommitFunc) CommitFunc

// RollbackFunc 是回滚链末端的调用形态（同 CommitFunc）。
type RollbackFunc func() error

// RollbackMiddleware 包装回滚链。
type RollbackMiddleware func(next RollbackFunc) RollbackFunc

// Hook 是一组驱动层中间件：哪种调用形状填了中间件就拦哪种，没填的原样透传（零值可用）。
// WithHook 按传入顺序嵌套，先传入者最外层，与 web / messaging 的中间件链是同一个直觉：
//
//	WithHook(a, b)：a 的中间件 → b 的中间件 → 驱动
//
// 中间件是 func(next XFunc) XFunc，next 是更内层的中间件、最终是驱动。拒绝、重试、
// 改写因此都是普通函数调用：
//
//   - 改写入参：把改过的 query / args / opts 传给 next，驱动收到的就是改过的；
//   - 拒绝调用：不调 next，直接返回错误（或一个替身结果——命中缓存就是这么做的）；
//   - 重试：多调几次 next；
//   - 观察结果集 / 事务：把 next 返回的 driver.Rows / driver.Tx 再包一层（span 跟到
//     结果集关闭、提交为止是这么做的）。
//
// 只拦查询、拒绝危险语句：
//
//	ignitisql.WithHook(ignitisql.Hook{
//		Query: func(next ignitisql.QueryFunc) ignitisql.QueryFunc {
//			return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
//				if forbidden(query) {
//					return nil, errors.New("statement not allowed")
//				}
//				return next(ctx, query, args)
//			}
//		},
//	})
//
// 约定：
//   - 只拦数据面：查询 / 执行 / 预编译 / 事务。建立连接、连接与语句的关闭、池管理面
//     （Ping / IsValid / ResetSession）原样透传——就绪探针每几秒一次的 Ping 不该刷屏。
//   - 透明：驱动的可选接口加了中间件照样生效——NamedValueChecker（pgx 靠它放行数组
//     参数）、ColumnConverter、Pinger 等。包装层漏掉哪个，哪个能力就「包一层就没了」。
//   - 经预编译语句执行时，Query / Exec 中间件拿到的 query 是应用预编译时传入的语句
//     文本，只读：语句已按它预编译，改 query 对 next 不生效（要改写就在 Prepare 里改）。
//   - ctx：中间件传给 next 的 ctx 就是驱动收到的 ctx。legacy 接口入口（Conn 的 Query /
//     Exec / Prepare / Begin、Stmt 的 Query / Exec）拿到 context.Background()。
//   - 入参归调用方：要改 args 就构造新切片传给 next，别原地改入参切片。
//   - 中间件自己包的 driver.Rows / driver.Stmt / driver.Tx，可选接口（如 RowsNextResultSet）
//     得自己透传。
//   - 中间件被全部连接共享、跑在调用方自己的 goroutine 上：实现必须可安全并发调用，
//     不得 panic（这里没有 recover，与框架"自起 goroutine 必兜底"的规则不同）。
type Hook struct {
	// Prepare 拦截预编译。返回的 driver.Stmt 会被本包再包一层，让它的查询 / 执行继续
	// 走 Query / Exec 中间件。
	Prepare PrepareMiddleware
	// Query 拦截查询：Conn.QueryContext 与 Stmt.QueryContext 走同一条链。
	Query QueryMiddleware
	// Exec 拦截执行：Conn.ExecContext 与 Stmt.ExecContext 走同一条链。
	Exec ExecMiddleware
	// BeginTx 拦截开启事务（opts 可改）。返回的 driver.Tx 会被本包再包一层，让提交 /
	// 回滚继续走 Commit / Rollback 中间件。
	BeginTx BeginTxMiddleware
	// Commit 拦截提交。
	Commit CommitMiddleware
	// Rollback 拦截回滚。
	Rollback RollbackMiddleware
}

// chain 把中间件按「先传入者最外层」包到 last（驱动调用）外面，nil 中间件跳过
// （与 messaging 的 chainPublish / chainSubscribe 同构）。
func chain[M ~func(F) F, F any](last F, mws []M) F {
	for _, mw := range slices.Backward(mws) {
		if mw != nil {
			last = mw(last)
		}
	}
	return last
}

// hookSet 把一组 Hook 按调用形状摊平：每种形状一列中间件（先传入者最外层）。WrapConnector
// 建一次、全部连接共享；用 chain 绑到具体的驱动对象（连接 / 语句 / 事务）上才是可调用的链。
type hookSet struct {
	prepare  []PrepareMiddleware
	query    []QueryMiddleware
	exec     []ExecMiddleware
	beginTx  []BeginTxMiddleware
	commit   []CommitMiddleware
	rollback []RollbackMiddleware
}

// newHookSet 摊平 hooks。全是零值 Hook（没有任何中间件）时返回 nil，调用方据此不包装。
func newHookSet(hooks []Hook) *hookSet {
	var s hookSet
	for _, h := range hooks {
		s.prepare = add(s.prepare, h.Prepare)
		s.query = add(s.query, h.Query)
		s.exec = add(s.exec, h.Exec)
		s.beginTx = add(s.beginTx, h.BeginTx)
		s.commit = add(s.commit, h.Commit)
		s.rollback = add(s.rollback, h.Rollback)
	}
	if s.prepare == nil && s.query == nil && s.exec == nil &&
		s.beginTx == nil && s.commit == nil && s.rollback == nil {
		return nil
	}
	return &s
}

// hasMiddleware 报告 hooks 里是否至少有一个中间件（全是零值 Hook = 没加）。
func hasMiddleware(hooks []Hook) bool { return newHookSet(hooks) != nil }

// add 把 mw 追加进链；nil 中间件（没填的形状）不占位。
func add[M ~func(F) F, F any](mws []M, mw M) []M {
	if mw != nil {
		mws = append(mws, mw)
	}
	return mws
}

// onStmt 报告是否有中间件管语句的查询 / 执行（没有就不必包 driver.Stmt）。
func (s *hookSet) onStmt() bool { return s.query != nil || s.exec != nil }

// onTx 报告是否有中间件管提交 / 回滚（没有就不必包 driver.Tx）。
func (s *hookSet) onTx() bool { return s.commit != nil || s.rollback != nil }
