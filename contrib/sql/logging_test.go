package sql

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// captureHandler 收集 slog 记录（并发安全；测试里驱动与日志都在同一 goroutine，锁是 -race 保险）。
type captureHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, r.Clone())
	h.mu.Unlock()
	return nil
}

func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

func (h *captureHandler) dump() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]slog.Record, len(h.records))
	copy(out, h.records)
	return out
}

// attr 取记录里 key 的值。
func attr(r slog.Record, key string) (slog.Value, bool) {
	var (
		v     slog.Value
		found bool
	)
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			v, found = a.Value, true
		}
		return true
	})
	return v, found
}

func TestLoggingSuccessDebug(t *testing.T) {
	// 成功调用：Debug；query / dur 在，默认无 args。预编译也记一行。
	h := &captureHandler{}
	p, err := Logging(WithLogger(slog.New(h)))
	if err != nil {
		t.Fatalf("Logging: %v", err)
	}
	db, _ := newFakeDB(t, "full", "fast", WithHook(p))
	ctx := context.Background()

	rows, err := db.QueryContext(ctx, "SELECT ok", int64(1))
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()
	res, err := db.ExecContext(ctx, "UPDATE t SET x = 1")
	if err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	_, _ = res.RowsAffected()
	st, err := db.PrepareContext(ctx, "SELECT ?")
	if err != nil {
		t.Fatalf("PrepareContext: %v", err)
	}
	_ = st.Close()

	recs := h.dump()
	if len(recs) != 3 {
		t.Fatalf("records = %d, want 3: %+v", len(recs), recs)
	}
	q := recs[0]
	if q.Level != slog.LevelDebug || q.Message != "sql: query" {
		t.Fatalf("record 0 = level %s msg %q, want Debug \"sql: query\"", q.Level, q.Message)
	}
	if v, ok := attr(q, "query"); !ok || v.String() != "SELECT ok" {
		t.Fatalf("query attr = %v (found=%v)", v, ok)
	}
	if v, ok := attr(q, "dur"); !ok {
		t.Fatalf("dur attr missing")
	} else if v.Kind() != slog.KindDuration {
		t.Fatalf("dur kind = %s, want Duration", v.Kind())
	}
	if _, ok := attr(q, "args"); ok {
		t.Fatal("args attr should be absent by default (sensitive data)")
	}

	e := recs[1]
	if e.Level != slog.LevelDebug || e.Message != "sql: exec" {
		t.Fatalf("record 1 = level %s msg %q, want Debug \"sql: exec\"", e.Level, e.Message)
	}
	if v, ok := attr(e, "rows_affected"); !ok || v.Int64() != 3 {
		t.Fatalf("rows_affected attr = %v (found=%v), want 3", v, ok)
	}

	pr := recs[2]
	if pr.Level != slog.LevelDebug || pr.Message != "sql: prepare" {
		t.Fatalf("record 2 = level %s msg %q, want Debug \"sql: prepare\"", pr.Level, pr.Message)
	}
	if v, ok := attr(pr, "query"); !ok || v.String() != "SELECT ?" {
		t.Fatalf("prepare query attr = %v (found=%v)", v, ok)
	}
	if _, ok := attr(pr, "rows_affected"); ok {
		t.Fatal("prepare must not carry rows_affected")
	}
}

func TestLoggingSlowWarn(t *testing.T) {
	// 慢调用（成功但耗时超过阈值）：Warn，附 threshold。睡眠 60ms >> 10ms 阈值，稳定。
	h := &captureHandler{}
	p, err := Logging(WithLogger(slog.New(h)), WithSlowThreshold(10*time.Millisecond))
	if err != nil {
		t.Fatalf("Logging: %v", err)
	}
	db, _ := newFakeDB(t, "full", "slow", WithHook(p))
	ctx := context.Background()

	rows, err := db.QueryContext(ctx, "SELECT slow")
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()

	recs := h.dump()
	if len(recs) != 1 {
		t.Fatalf("records = %d, want 1", len(recs))
	}
	r := recs[0]
	if r.Level != slog.LevelWarn {
		t.Fatalf("level = %s, want Warn", r.Level)
	}
	if v, ok := attr(r, "threshold"); !ok || v.Duration() != 10*time.Millisecond {
		t.Fatalf("threshold attr = %v (found=%v)", v, ok)
	}
	if _, ok := attr(r, "err"); ok {
		t.Fatal("slow call is a success; err attr must be absent")
	}
}

func TestLoggingFailureError(t *testing.T) {
	// 失败调用：Error，附 err；不算慢（先判错误）。
	h := &captureHandler{}
	p, err := Logging(WithLogger(slog.New(h)), WithSlowThreshold(10*time.Millisecond))
	if err != nil {
		t.Fatalf("Logging: %v", err)
	}
	db, _ := newFakeDB(t, "full", "slow", WithHook(p))
	ctx := context.Background()

	if _, err := db.QueryContext(ctx, "SELECT boom"); err == nil {
		t.Fatal("QueryContext(boom) should fail")
	}

	recs := h.dump()
	if len(recs) != 1 {
		t.Fatalf("records = %d, want 1", len(recs))
	}
	r := recs[0]
	if r.Level != slog.LevelError {
		t.Fatalf("level = %s, want Error", r.Level)
	}
	if v, ok := attr(r, "err"); !ok || !strings.Contains(v.String(), "fake: query failed") {
		t.Fatalf("err attr = %v (found=%v)", v, ok)
	}
	if _, ok := attr(r, "threshold"); ok {
		t.Fatal("failed call is not slow; threshold attr must be absent")
	}
}

func TestLoggingTransactionOps(t *testing.T) {
	// begin / commit / rollback：无 query / args 属性，只有 dur。
	h := &captureHandler{}
	p, err := Logging(WithLogger(slog.New(h)))
	if err != nil {
		t.Fatalf("Logging: %v", err)
	}
	db, _ := newFakeDB(t, "full", "fast", WithHook(p))
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	recs := h.dump()
	if len(recs) != 4 {
		t.Fatalf("records = %d, want 4", len(recs))
	}
	for i, want := range []struct {
		level slog.Level
		msg   string
	}{
		{slog.LevelDebug, "sql: begin"},
		{slog.LevelDebug, "sql: commit"},
		{slog.LevelDebug, "sql: begin"},
		{slog.LevelDebug, "sql: rollback"},
	} {
		r := recs[i]
		if r.Level != want.level || r.Message != want.msg {
			t.Fatalf("record %d = level %s msg %q, want %s %q", i, r.Level, r.Message, want.level, want.msg)
		}
		if _, ok := attr(r, "query"); ok {
			t.Fatalf("record %d (%s) must not carry a query attr", i, want.msg)
		}
		if _, ok := attr(r, "args"); ok {
			t.Fatalf("record %d (%s) must not carry an args attr", i, want.msg)
		}
	}
}

func TestLoggingWithArgs(t *testing.T) {
	// WithArgs 显式开启：参数（值的形态）记进日志。
	h := &captureHandler{}
	p, err := Logging(WithLogger(slog.New(h)), WithArgs())
	if err != nil {
		t.Fatalf("Logging: %v", err)
	}
	db, _ := newFakeDB(t, "full", "fast", WithHook(p))
	ctx := context.Background()

	rows, err := db.QueryContext(ctx, "SELECT ?", int64(42), "name")
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()

	recs := h.dump()
	if len(recs) != 1 {
		t.Fatalf("records = %d, want 1", len(recs))
	}
	v, ok := attr(recs[0], "args")
	if !ok {
		t.Fatal("args attr missing despite WithArgs()")
	}
	// args 是 []driver.Value（= []any），按 JSON 编码断言内容与顺序。
	got, err := json.Marshal(v.Any())
	if err != nil {
		t.Fatalf("marshal args: %v", err)
	}
	if string(got) != `[42,"name"]` {
		t.Fatalf("args = %s, want [42,\"name\"]", got)
	}
}

func TestLoggingOptionsValidation(t *testing.T) {
	// WithSlowThreshold：显式 0 = 关闭判定（默认）；负数在构造期报错。
	if _, err := Logging(WithSlowThreshold(-time.Millisecond)); err == nil {
		t.Fatal("Logging(negative slow threshold) should fail")
	} else if !strings.Contains(err.Error(), "slow threshold") {
		t.Fatalf("err = %v, want slow threshold message", err)
	}
	if _, err := Logging(WithSlowThreshold(0)); err != nil {
		t.Fatalf("Logging(explicit 0 = disabled) = %v, want nil", err)
	}
	if _, err := Logging(); err != nil {
		t.Fatalf("Logging() = %v, want nil", err)
	}
	// nil logger 读 slog.Default()（不 panic、不写它）。
	p, err := Logging(WithLogger(nil))
	if err != nil {
		t.Fatalf("Logging(nil logger) = %v", err)
	}
	if p.Prepare == nil || p.Query == nil || p.Exec == nil || p.BeginTx == nil || p.Commit == nil || p.Rollback == nil {
		t.Fatal("Logging must fill all six middleware fields")
	}
}

func TestLoggingDefaultLoggerIsSlogDefault(t *testing.T) {
	// 未注入 logger → 读 slog.Default()：记录到达默认 logger 的 handler。
	// slog.SetDefault 是全局写，测试里改回来（本包从不改它，这里只为观察）。
	prev := slog.Default()
	h := &captureHandler{}
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(prev) })

	p, err := Logging()
	if err != nil {
		t.Fatalf("Logging: %v", err)
	}
	db, _ := newFakeDB(t, "full", "fast", WithHook(p))
	ctx := context.Background()
	rows, err := db.QueryContext(ctx, "SELECT default")
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()

	recs := h.dump()
	if len(recs) != 1 {
		t.Fatalf("records = %d, want 1", len(recs))
	}
	if recs[0].Message != "sql: query" {
		t.Fatalf("message = %q", recs[0].Message)
	}
}
