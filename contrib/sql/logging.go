package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"log/slog"
	"time"
)

// LoggingOption 配置 Logging 钩子。
type LoggingOption func(*loggingOptions)

type loggingOptions struct {
	logger *slog.Logger
	slow   time.Duration
	args   bool
}

// WithLogger 设置记录日志的 logger；未注入（没传或传了 nil）读 slog.Default()，
// 从不修改它（DESIGN §15.1）。
func WithLogger(l *slog.Logger) LoggingOption {
	return func(o *loggingOptions) { o.logger = l }
}

// WithSlowThreshold 启用慢调用判定：超过阈值的成功调用记 Warn（附阈值）。
// 显式 0 = 关闭判定（默认）；负数非法，Logging 构造期返回错误。
func WithSlowThreshold(d time.Duration) LoggingOption {
	return func(o *loggingOptions) { o.slow = d }
}

// WithArgs 把调用参数也记进日志（driver.NamedValue 的值形态）。
// 默认不记——参数可能包含敏感数据（密码、个人数据），显式开启才记录。
func WithArgs() LoggingOption {
	return func(o *loggingOptions) { o.args = true }
}

// Logging 返回把每次数据面调用记入 slog 的钩子（一行一条，msg 为 "sql: <op>"）：
//   - 成功：Debug（attrs：query / dur / rows_affected / args）
//   - 慢调用（成功且耗时超过 WithSlowThreshold）：Warn（附 threshold）
//   - 失败：Error（附 err）
//
// 六种调用形状都拦；事务只有 dur（begin / commit / rollback 不带 query / args）。
// 耗时量的是 next——更内层的中间件加驱动，不含结果集的读取；所以与其他中间件一起用时把
// Logging 放在最外面（WithHook 先传入者最外层），量的才是整次调用。
func Logging(opts ...LoggingOption) (Hook, error) {
	o := loggingOptions{}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	if o.slow < 0 {
		return Hook{}, fmt.Errorf("sql: logging slow threshold must not be negative, got %s", o.slow)
	}
	logger := o.logger
	if logger == nil {
		logger = slog.Default()
	}
	h := &loggingHook{logger: logger, slow: o.slow, args: o.args}
	return Hook{
		Prepare:  h.Prepare,
		Query:    h.Query,
		Exec:     h.Exec,
		BeginTx:  h.BeginTx,
		Commit:   h.Commit,
		Rollback: h.Rollback,
	}, nil
}

// loggingHook 是 Logging 的六个中间件。无状态（除配置），可并发。
type loggingHook struct {
	logger *slog.Logger
	slow   time.Duration // 0 = 不做慢判定
	args   bool
}

func (h *loggingHook) Prepare(next PrepareFunc) PrepareFunc {
	return func(ctx context.Context, query string) (driver.Stmt, error) {
		start := time.Now()
		stmt, err := next(ctx, query)
		h.log(ctx, "prepare", query, nil, time.Since(start), err, 0)
		return stmt, err
	}
}

func (h *loggingHook) Query(next QueryFunc) QueryFunc {
	return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
		start := time.Now()
		rows, err := next(ctx, query, args)
		h.log(ctx, "query", query, args, time.Since(start), err, 0)
		return rows, err
	}
}

func (h *loggingHook) Exec(next ExecFunc) ExecFunc {
	return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
		start := time.Now()
		res, err := next(ctx, query, args)
		var rows int64
		if err == nil {
			rows = rowsOf(res)
		}
		h.log(ctx, "exec", query, args, time.Since(start), err, rows)
		return res, err
	}
}

func (h *loggingHook) BeginTx(next BeginTxFunc) BeginTxFunc {
	return func(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
		start := time.Now()
		tx, err := next(ctx, opts)
		h.log(ctx, "begin", "", nil, time.Since(start), err, 0)
		return tx, err
	}
}

func (h *loggingHook) Commit(next CommitFunc) CommitFunc {
	return func() error {
		start := time.Now()
		err := next()
		h.log(context.Background(), "commit", "", nil, time.Since(start), err, 0)
		return err
	}
}

func (h *loggingHook) Rollback(next RollbackFunc) RollbackFunc {
	return func() error {
		start := time.Now()
		err := next()
		h.log(context.Background(), "rollback", "", nil, time.Since(start), err, 0)
		return err
	}
}

// log 记一条 "sql: <op>"：成功 Debug；成功但超过阈值 Warn（附 threshold）；失败 Error
// （附 err）。rows 是 exec 的影响行数，> 0 才记。
func (h *loggingHook) log(ctx context.Context, op, query string, args []driver.NamedValue, d time.Duration, err error, rows int64) {
	level := slog.LevelDebug
	attrs := make([]slog.Attr, 0, 4)
	if query != "" {
		attrs = append(attrs, slog.String("query", query))
	}
	attrs = append(attrs, slog.Duration("dur", d))
	switch {
	case err != nil:
		level = slog.LevelError
		attrs = append(attrs, slog.Any("err", err))
	case h.slow > 0 && d > h.slow:
		level = slog.LevelWarn
		attrs = append(attrs, slog.Duration("threshold", h.slow))
	}
	if rows > 0 {
		attrs = append(attrs, slog.Int64("rows_affected", rows))
	}
	if h.args && len(args) > 0 {
		vals := make([]driver.Value, len(args))
		for i, a := range args {
			vals[i] = a.Value
		}
		attrs = append(attrs, slog.Any("args", vals))
	}
	h.logger.LogAttrs(ctx, level, "sql: "+op, attrs...)
}

// rowsOf 读取 Result 的影响行数（Result 为 nil 时按未知计 0；部分驱动对无返回语句返回 nil）。
func rowsOf(res driver.Result) int64 {
	if res == nil {
		return 0
	}
	n, _ := res.RowsAffected()
	return n
}
