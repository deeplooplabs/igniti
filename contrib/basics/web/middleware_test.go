package web_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/basics/web"
)

func newLogCapture(t *testing.T) (*slog.Logger, func() []map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return logger, func() []map[string]any {
		t.Helper()
		var records []map[string]any
		text := strings.TrimSpace(buf.String())
		if text == "" {
			return records
		}
		for line := range strings.SplitSeq(text, "\n") {
			var rec map[string]any
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("解析日志失败: %v (%s)", err, line)
			}
			records = append(records, rec)
		}
		return records
	}
}

func TestChain_OrderAndNilHandling(t *testing.T) {
	var order []string
	mw := func(name string) web.Middleware {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, name+">")
				next.ServeHTTP(w, r)
				order = append(order, "<"+name)
			})
		}
	}

	h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		order = append(order, "handler")
	}), mw("A"), nil, mw("B"))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))

	if got, want := strings.Join(order, " "), "A> B> handler <B <A"; got != want {
		t.Fatalf("执行顺序 = %q, want %q", got, want)
	}

	rec := httptest.NewRecorder()
	web.Chain(nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("Chain(nil) 状态码 = %d, want 404", rec.Code)
	}
}

func TestRequestID(t *testing.T) {
	var seen string
	h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = web.RequestIDFromContext(r.Context())
	}), web.RequestID())

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	id := rec.Header().Get("X-Request-Id")
	if len(id) != 32 {
		t.Fatalf("自动生成的请求 ID = %q，期望 32 位十六进制", id)
	}
	if _, err := hex.DecodeString(id); err != nil {
		t.Fatalf("自动生成的请求 ID 不是合法十六进制: %v", err)
	}
	if seen != id {
		t.Errorf("context 中的请求 ID = %q，响应头 = %q", seen, id)
	}

	// 合法的传入 ID 原样沿用。
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Request-Id", "req-123.abc_DEF")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if got := rec.Header().Get("X-Request-Id"); got != "req-123.abc_DEF" {
		t.Errorf("传入的合法请求 ID 应沿用，得到 %q", got)
	}
	if seen != "req-123.abc_DEF" {
		t.Errorf("context 中的请求 ID = %q", seen)
	}

	// 非法传入 ID（空格、control 字符、超长）一律替换为新生成的随机 ID。
	for _, bad := range []string{"has space", "tab\tid", strings.Repeat("a", 129)} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("X-Request-Id", bad)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		got := rec.Header().Get("X-Request-Id")
		if got == bad || len(got) != 32 {
			t.Errorf("非法请求 ID %q 应被替换为 32 位随机串，得到 %q", bad, got)
		}
	}

	if web.RequestIDFromContext(context.Background()) != "" {
		t.Error("无请求 ID 的 context 应返回空串")
	}
	var nilCtx context.Context
	if web.RequestIDFromContext(nilCtx) != "" {
		t.Error("nil context 应返回空串")
	}
}

func TestAccessLog_RecordsStatusBytesAndRequestID(t *testing.T) {
	logger, logs := newLogCapture(t)
	h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("hello"))
	}), web.RequestID(), web.AccessLog(logger))

	req := httptest.NewRequest(http.MethodPost, "/orders?x=1", nil)
	req.Header.Set("X-Request-Id", "req-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	recs := logs()
	if len(recs) != 1 {
		t.Fatalf("日志条数 = %d, want 1", len(recs))
	}
	m := recs[0]
	if m["level"] != "INFO" || m["msg"] != "web: request" {
		t.Errorf("level/msg = %v / %v", m["level"], m["msg"])
	}
	if m["method"] != http.MethodPost || m["path"] != "/orders" {
		t.Errorf("method/path = %v / %v", m["method"], m["path"])
	}
	if m["status"] != float64(http.StatusCreated) {
		t.Errorf("status = %v, want 201", m["status"])
	}
	if m["bytes"] != float64(5) {
		t.Errorf("bytes = %v, want 5", m["bytes"])
	}
	if m["request_id"] != "req-1" {
		t.Errorf("request_id = %v, want req-1", m["request_id"])
	}
	if _, ok := m["duration"]; !ok {
		t.Error("缺少 duration 字段")
	}
}

func TestAccessLog_DefaultsTo200AndRecords500AsError(t *testing.T) {
	t.Run("handler writes nothing", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		h := web.Chain(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), web.AccessLog(logger))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/empty", nil))
		recs := logs()
		if len(recs) != 1 {
			t.Fatalf("日志条数 = %d, want 1", len(recs))
		}
		if recs[0]["status"] != float64(http.StatusOK) || recs[0]["bytes"] != float64(0) {
			t.Errorf("status/bytes = %v / %v, want 200 / 0", recs[0]["status"], recs[0]["bytes"])
		}
		if _, ok := recs[0]["request_id"]; ok {
			t.Error("没有 RequestID 中间件时不应出现 request_id")
		}
	})

	t.Run("5xx uses error level", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}), web.AccessLog(logger))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/boom", nil))
		recs := logs()
		if len(recs) != 1 {
			t.Fatalf("日志条数 = %d, want 1", len(recs))
		}
		if recs[0]["level"] != "ERROR" {
			t.Errorf("level = %v, want ERROR", recs[0]["level"])
		}
	})
}

func TestRecover_PanicWrites500ProblemAndLogs(t *testing.T) {
	logger, logs := newLogCapture(t)
	h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	}), web.RequestID(), web.Recover(logger))

	req := httptest.NewRequest(http.MethodGet, "/panic", nil)
	req.Header.Set("X-Request-Id", "req-p")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("状态码 = %d, want 500", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var p web.Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("响应体不是合法 Problem JSON: %v (%s)", err, rec.Body.String())
	}
	if p.Status != 500 || p.Title != "Internal Server Error" || p.Detail != "" {
		t.Errorf("Problem = %+v", p)
	}

	recs := logs()
	if len(recs) != 1 {
		t.Fatalf("日志条数 = %d, want 1", len(recs))
	}
	m := recs[0]
	if m["level"] != "ERROR" || m["msg"] != "web: panic recovered" {
		t.Errorf("level/msg = %v / %v", m["level"], m["msg"])
	}
	if m["panic"] != "boom" || m["method"] != http.MethodGet || m["path"] != "/panic" {
		t.Errorf("panic/method/path = %v / %v / %v", m["panic"], m["method"], m["path"])
	}
	if m["request_id"] != "req-p" {
		t.Errorf("request_id = %v, want req-p", m["request_id"])
	}
	stack, _ := m["stack"].(string)
	if !strings.Contains(stack, "goroutine") {
		t.Errorf("stack 字段不含 goroutine 堆栈: %q", stack)
	}
}

func TestRecover_RepanicsAbortHandler(t *testing.T) {
	logger, logs := newLogCapture(t)
	h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic(http.ErrAbortHandler)
	}), web.Recover(logger))

	var got any
	func() {
		defer func() { got = recover() }()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	if got != http.ErrAbortHandler {
		t.Fatalf("recover = %v, want http.ErrAbortHandler", got)
	}
	if recs := logs(); len(recs) != 0 {
		t.Errorf("ErrAbortHandler 不应记录日志: %v", recs)
	}
}

func TestRecover_PanicAfterWriteAbortsWithoutProblem(t *testing.T) {
	logger, logs := newLogCapture(t)
	h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("partial"))
		panic("late boom")
	}), web.Recover(logger))

	rec := httptest.NewRecorder()
	var got any
	func() {
		defer func() { got = recover() }()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/partial", nil))
	}()
	if got != http.ErrAbortHandler {
		t.Fatalf("recover = %v, want http.ErrAbortHandler", got)
	}
	if rec.Code != http.StatusAccepted || rec.Body.String() != "partial" {
		t.Errorf("响应 = %d %q，不应被改写", rec.Code, rec.Body.String())
	}
	recs := logs()
	if len(recs) != 1 || recs[0]["msg"] != "web: panic recovered" {
		t.Errorf("日志 = %v", recs)
	}
}

func TestResponseWriter_FlushAndHijackPassthrough(t *testing.T) {
	var (
		flushErr   error
		hijackerOK bool
		hijackErr  error
		controller bool
	)
	logger, _ := newLogCapture(t)
	h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		controller = rc != nil
		flushErr = rc.Flush()
		_, hijackerOK = w.(http.Hijacker)
		_, _, hijackErr = rc.Hijack()
	}), web.AccessLog(logger))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if !controller {
		t.Fatal("ResponseController 为 nil")
	}
	if flushErr != nil || !rec.Flushed {
		t.Errorf("Flush: err = %v, recorder.Flushed = %v", flushErr, rec.Flushed)
	}
	if !hijackerOK {
		t.Error("包装后的 ResponseWriter 应保留 http.Hijacker 接口断言能力（不支持时返回 ErrNotSupported）")
	}
	if !errors.Is(hijackErr, http.ErrNotSupported) {
		t.Errorf("ResponseRecorder 不支持 Hijack，err = %v, want ErrNotSupported", hijackErr)
	}
}

func TestTimeout_FastResponsePassesThrough(t *testing.T) {
	h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Test", "yes")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("done"))
	}), web.Timeout(time.Second))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/fast", nil))
	if rec.Code != http.StatusCreated || rec.Body.String() != "done" {
		t.Fatalf("响应 = %d %q, want 201 %q", rec.Code, rec.Body.String(), "done")
	}
	if got := rec.Header().Get("X-Test"); got != "yes" {
		t.Errorf("X-Test = %q, want yes", got)
	}
}

func TestTimeout_TimesOutAndDiscardsLateWrites(t *testing.T) {
	release := make(chan struct{})
	writeErrCh := make(chan error, 1)
	handlerDone := make(chan struct{})
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		<-r.Context().Done()
		<-release // 等测试确认超时响应已写出，再尝试写入
		_, err := w.Write([]byte("late"))
		writeErrCh <- err
	})
	h := web.Chain(inner, web.Timeout(20*time.Millisecond))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/slow", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("状态码 = %d, want 503", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var p web.Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("响应体不是合法 Problem JSON: %v (%s)", err, rec.Body.String())
	}
	if p.Status != 503 || p.Title != "Service Unavailable" || !strings.Contains(p.Detail, "timed out") {
		t.Errorf("Problem = %+v", p)
	}

	close(release)
	select {
	case err := <-writeErrCh:
		if !errors.Is(err, http.ErrHandlerTimeout) {
			t.Errorf("超时后 handler 写入 err = %v, want http.ErrHandlerTimeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("超时后 handler 未观察到 ctx 取消并退出")
	}
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("handler goroutine 未退出")
	}
}

func TestTimeout_ParentContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	release := make(chan struct{})
	handlerDone := make(chan struct{})
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		close(started)
		<-r.Context().Done()
		<-release // 保证 handler 不会在 Timeout 选中 ctx.Done 之前返回
	})
	h := web.Chain(inner, web.Timeout(5*time.Second))

	go func() {
		<-started
		cancel()
	}()

	req := httptest.NewRequest(http.MethodGet, "/canceled", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("状态码 = %d, want 503", rec.Code)
	}
	var p web.Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("响应体不是合法 Problem JSON: %v", err)
	}
	if p.Status != 503 || !strings.Contains(p.Detail, "canceled") {
		t.Errorf("Problem = %+v", p)
	}

	close(release)
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("handler goroutine 未退出")
	}
}

func TestTimeout_PropagatesPanic(t *testing.T) {
	h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	}), web.Timeout(time.Second))

	var got any
	func() {
		defer func() { got = recover() }()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	}()
	if got != "boom" {
		t.Fatalf("recover = %v, want boom", got)
	}
}

// 超时分支选定后 handler 才 panic：503 已写出、无法再改写，
// panic 必须由收尾 goroutine 记一条 Error 日志（带 method/path/panic/stack），
// 且 handler 与收尾 goroutine 都退出、不泄漏。
func TestTimeout_PanicAfterTimeoutIsLoggedWithoutLeak(t *testing.T) {
	// 收尾 goroutine 异步写日志缓冲，读写必须各自持锁（newLogCapture 的 buffer 不加锁）。
	var (
		mu  sync.Mutex
		buf bytes.Buffer
	)
	locked := lockedWriterFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	})
	logger := slog.New(slog.NewJSONHandler(locked, &slog.HandlerOptions{Level: slog.LevelDebug}))
	logs := func() []map[string]any {
		t.Helper()
		mu.Lock()
		text := strings.TrimSpace(buf.String())
		mu.Unlock()
		var records []map[string]any
		if text == "" {
			return records
		}
		for line := range strings.SplitSeq(text, "\n") {
			var rec map[string]any
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("解析日志失败: %v (%s)", err, line)
			}
			records = append(records, rec)
		}
		return records
	}

	prev := slog.Default()
	slog.SetDefault(logger)
	defer slog.SetDefault(prev)

	base := runtime.NumGoroutine()
	release := make(chan struct{})
	handlerDone := make(chan struct{})
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		<-r.Context().Done() // 等超时分支选定（503 已写出）
		<-release            // 再等测试确认超时响应，然后才 panic
		panic("late boom")   // 此时的 panicCh 已无人接收，由收尾 goroutine 兜底
	})
	h := web.Chain(inner, web.Timeout(20*time.Millisecond))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/late-panic", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("状态码 = %d, want 503", rec.Code)
	}

	// handler goroutine panic 后退出。
	close(release)
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("handler goroutine 未退出")
	}

	// 收尾 goroutine 记一条 Error 日志（异步，带 deadline 轮询）。
	var m map[string]any
	deadline := time.Now().Add(2 * time.Second)
	for m == nil && time.Now().Before(deadline) {
		for _, lr := range logs() {
			if lr["msg"] == "web: panic after timeout" {
				m = lr
			}
		}
		if m == nil {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if m == nil {
		t.Fatal("超时后到达的 panic 未被记日志")
	}
	if m["level"] != "ERROR" {
		t.Errorf("level = %v, want ERROR", m["level"])
	}
	if m["method"] != http.MethodGet || m["path"] != "/late-panic" || m["panic"] != "late boom" {
		t.Errorf("method/path/panic = %v / %v / %v", m["method"], m["path"], m["panic"])
	}
	stack, _ := m["stack"].(string)
	if !strings.Contains(stack, "goroutine") {
		t.Errorf("stack 字段不含 goroutine 堆栈: %q", stack)
	}

	// 收尾 goroutine 在记录日志后结束，goroutine 数回落到基线（不泄漏）。
	deadline = time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > base && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base {
		t.Errorf("疑似 goroutine 泄漏：基线 %d，现在 %d", base, n)
	}
}

// lockedWriterFunc 把 func([]byte) (int, error) 适配为 io.Writer（加锁逻辑由调用方闭包提供）。
type lockedWriterFunc func(p []byte) (int, error)

func (f lockedWriterFunc) Write(p []byte) (int, error) { return f(p) }

func TestTimeout_NonPositiveDurationIsNoop(t *testing.T) {
	for _, d := range []time.Duration{0, -time.Second} {
		h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("ok"))
		}), web.Timeout(d))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
			t.Errorf("Timeout(%v): 响应 = %d %q", d, rec.Code, rec.Body.String())
		}
	}
}
