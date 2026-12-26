package web_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/basics/web"
)

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestProblemError(t *testing.T) {
	cases := []struct {
		name string
		p    *web.Problem
		want string
	}{
		{"title and detail", &web.Problem{Status: 404, Title: "Not Found", Detail: "order missing"}, "404 Not Found: order missing"},
		{"title falls back to status text", &web.Problem{Status: 404, Detail: "order missing"}, "404 Not Found: order missing"},
		{"detail only with unknown status", &web.Problem{Status: 799, Detail: "weird"}, "799: weird"},
		{"status only with unknown status", &web.Problem{Status: 799}, "http 799"},
		{"nil receiver", nil, "<nil>"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.p.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestErrorfAndErrorsAs(t *testing.T) {
	p := web.Errorf(http.StatusConflict, "order %d exists", 7)
	if p.Status != http.StatusConflict || p.Title != "Conflict" || p.Detail != "order 7 exists" {
		t.Fatalf("Errorf = %+v", p)
	}
	wrapped := fmt.Errorf("create order: %w", p)
	var got *web.Problem
	if !errors.As(wrapped, &got) || got != p {
		t.Errorf("errors.As 未找到原始 *Problem: %v", got)
	}
}

func TestDefaultErrorMapper(t *testing.T) {
	problem := &web.Problem{Status: http.StatusTeapot, Title: "Teapot", Detail: "short and stout"}

	t.Run("nil", func(t *testing.T) {
		if got := web.DefaultErrorMapper(nil); got != nil {
			t.Errorf("DefaultErrorMapper(nil) = %+v, want nil", got)
		}
	})

	t.Run("problem passthrough", func(t *testing.T) {
		if got := web.DefaultErrorMapper(problem); got != problem {
			t.Errorf("got %p, want %p", got, problem)
		}
	})

	t.Run("wrapped problem", func(t *testing.T) {
		if got := web.DefaultErrorMapper(fmt.Errorf("wrap: %w", problem)); got != problem {
			t.Errorf("got %p, want %p", got, problem)
		}
	})

	t.Run("max bytes error", func(t *testing.T) {
		err := fmt.Errorf("decode: %w", &http.MaxBytesError{Limit: 10})
		got := web.DefaultErrorMapper(err)
		if got.Status != http.StatusRequestEntityTooLarge || got.Detail != "request body too large" {
			t.Errorf("got %+v", got)
		}
	})

	t.Run("deadline exceeded", func(t *testing.T) {
		got := web.DefaultErrorMapper(fmt.Errorf("db: %w", context.DeadlineExceeded))
		if got.Status != http.StatusGatewayTimeout || got.Detail != "request timed out" {
			t.Errorf("got %+v", got)
		}
	})

	t.Run("unknown error hides detail", func(t *testing.T) {
		got := web.DefaultErrorMapper(errors.New("secret dsn leaked"))
		if got.Status != 500 || got.Title != "Internal Server Error" || got.Detail != "" {
			t.Errorf("got %+v", got)
		}
	})
}

func TestJSON(t *testing.T) {
	t.Run("writes status header and body", func(t *testing.T) {
		rec := httptest.NewRecorder()
		if err := web.JSON(rec, http.StatusCreated, map[string]int{"id": 7}); err != nil {
			t.Fatalf("JSON() = %v", err)
		}
		if rec.Code != http.StatusCreated {
			t.Errorf("status = %d, want 201", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
			t.Errorf("Content-Type = %q", ct)
		}
		if got, want := rec.Body.String(), "{\"id\":7}\n"; got != want {
			t.Errorf("body = %q, want %q", got, want)
		}
	})

	t.Run("invalid status writes nothing", func(t *testing.T) {
		for _, code := range []int{0, 99, 1000} {
			rec := httptest.NewRecorder()
			if err := web.JSON(rec, code, "x"); err == nil {
				t.Errorf("JSON(status=%d) = nil, want error", code)
			}
			if rec.Body.Len() != 0 || rec.Header().Get("Content-Type") != "" {
				t.Errorf("JSON(status=%d) 失败时不应写响应", code)
			}
		}
	})

	t.Run("encode error writes nothing", func(t *testing.T) {
		rec := httptest.NewRecorder()
		if err := web.JSON(rec, http.StatusOK, make(chan int)); err == nil {
			t.Fatal("JSON(chan) = nil, want error")
		}
		if rec.Body.Len() != 0 || rec.Header().Get("Content-Type") != "" {
			t.Error("编码失败时不应写响应")
		}
	})
}

func TestDecode(t *testing.T) {
	type input struct {
		Name  string `json:"name"`
		Count int    `json:"count"`
	}

	t.Run("success", func(t *testing.T) {
		var in input
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(` {"name":"a","count":2} `))
		if err := web.Decode(req, &in); err != nil {
			t.Fatalf("Decode() = %v", err)
		}
		if in.Name != "a" || in.Count != 2 {
			t.Errorf("解码结果 = %+v", in)
		}
	})

	t.Run("client errors are problems", func(t *testing.T) {
		cases := []struct {
			name       string
			body       string
			dst        func() any
			wantStatus int
			wantDetail string
		}{
			{"unknown field", `{"name":"a","extra":1}`, func() any { return &input{} }, 400, `unknown field "extra"`},
			{"empty body", ``, func() any { return &input{} }, 400, "empty"},
			{"multiple values", `{"name":"a"} {}`, func() any { return &input{} }, 400, "multiple JSON values"},
			{"trailing garbage", `{"name":"a"} x`, func() any { return &input{} }, 400, "invalid request body"},
			{"type mismatch", `{"name":1}`, func() any { return &input{} }, 400, "cannot unmarshal"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
				err := web.Decode(req, tc.dst())
				var p *web.Problem
				if !errors.As(err, &p) {
					t.Fatalf("Decode() = %v (%T), want *Problem", err, err)
				}
				if p.Status != tc.wantStatus || !strings.Contains(p.Detail, tc.wantDetail) {
					t.Errorf("Problem = %+v, want status %d detail containing %q", p, tc.wantStatus, tc.wantDetail)
				}
			})
		}
	})

	t.Run("nil request or body", func(t *testing.T) {
		if err := web.Decode(nil, &input{}); err == nil {
			t.Error("Decode(nil) = nil, want error")
		}
		req := httptest.NewRequest(http.MethodPost, "/", nil)
		req.Body = nil
		if err := web.Decode(req, &input{}); err == nil {
			t.Error("Decode(body=nil) = nil, want error")
		}
	})

	t.Run("bad destination is a plain error (500)", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			dst  any
		}{
			{"non-pointer", input{}},
			{"nil", nil},
		} {
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"a"}`))
			err := web.Decode(req, tc.dst)
			if err == nil {
				t.Fatalf("%s: Decode() = nil, want error", tc.name)
			}
			var p *web.Problem
			if errors.As(err, &p) {
				t.Fatalf("%s: 调用方 bug 不应伪装成 400 Problem: %+v", tc.name, p)
			}
			if got := web.DefaultErrorMapper(err).Status; got != http.StatusInternalServerError {
				t.Errorf("%s: 默认映射状态码 = %d, want 500", tc.name, got)
			}
		}
	})
}

func TestMaxBody_WithDecodeAndHandle(t *testing.T) {
	type input struct {
		Name string `json:"name"`
	}
	newHandler := func() http.Handler {
		return web.Chain(web.Handle(func(w http.ResponseWriter, r *http.Request) error {
			var in input
			if err := web.Decode(r, &in); err != nil {
				return err
			}
			return web.JSON(w, http.StatusOK, in)
		}, web.WithHandlerLogger(silentLogger())), web.MaxBody(10))
	}

	t.Run("over limit returns 413 problem", func(t *testing.T) {
		rec := httptest.NewRecorder()
		newHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"0123456789abcdef"}`)))
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("状态码 = %d, want 413 (%s)", rec.Code, rec.Body.String())
		}
		var p web.Problem
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
			t.Fatalf("响应体不是合法 Problem JSON: %v", err)
		}
		if p.Status != 413 || p.Detail != "request body too large" {
			t.Errorf("Problem = %+v", p)
		}
	})

	t.Run("exact limit allowed", func(t *testing.T) {
		body := `{"name":"a"}`
		rec := httptest.NewRecorder()
		h := web.Chain(
			web.Handle(func(w http.ResponseWriter, r *http.Request) error {
				var in input
				if err := web.Decode(r, &in); err != nil {
					return err
				}
				return web.JSON(w, http.StatusOK, in)
			}, web.WithHandlerLogger(silentLogger())),
			web.MaxBody(int64(len(body))),
		)
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("状态码 = %d, want 200 (%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("negative limit is passthrough", func(t *testing.T) {
		big := strings.Repeat("x", 100)
		h := web.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			_, _ = w.Write(b)
		}), web.MaxBody(-1))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(big)))
		if rec.Code != http.StatusOK || rec.Body.String() != big {
			t.Errorf("响应 = %d %q, want 200 原样回显", rec.Code, rec.Body.String())
		}
	})
}

func TestHandle(t *testing.T) {
	t.Run("success writes JSON without error log", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		h := web.Handle(func(w http.ResponseWriter, r *http.Request) error {
			if got := web.RequestIDFromContext(r.Context()); got != "req-ok" {
				t.Errorf("context 请求 ID = %q", got)
			}
			return web.JSON(w, http.StatusCreated, map[string]string{"name": "x"})
		}, web.WithHandlerLogger(logger))
		h = web.Chain(h, web.RequestID())

		req := httptest.NewRequest(http.MethodPost, "/orders", nil)
		req.Header.Set("X-Request-Id", "req-ok")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated || rec.Body.String() != "{\"name\":\"x\"}\n" {
			t.Errorf("响应 = %d %q", rec.Code, rec.Body.String())
		}
		if recs := logs(); len(recs) != 0 {
			t.Errorf("成功请求不应产生日志: %v", recs)
		}
	})

	t.Run("problem returned by handler is written as-is", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		h := web.Handle(func(w http.ResponseWriter, r *http.Request) error {
			return web.Errorf(http.StatusNotFound, "order %s missing", "x")
		}, web.WithHandlerLogger(logger))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/x", nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("状态码 = %d, want 404", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
			t.Errorf("Content-Type = %q", ct)
		}
		var p web.Problem
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
			t.Fatalf("响应体不是合法 Problem JSON: %v", err)
		}
		if p.Status != 404 || p.Title != "Not Found" || p.Detail != "order x missing" {
			t.Errorf("Problem = %+v", p)
		}
		if recs := logs(); len(recs) != 0 {
			t.Errorf("4xx 不应记 Error 日志: %v", recs)
		}
	})

	t.Run("plain error becomes 500 without leaking and is logged", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		h := web.Chain(web.Handle(func(w http.ResponseWriter, r *http.Request) error {
			return errors.New("secret dsn leaked")
		}, web.WithHandlerLogger(logger)), web.RequestID())

		req := httptest.NewRequest(http.MethodGet, "/orders", nil)
		req.Header.Set("X-Request-Id", "req-err")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("状态码 = %d, want 500", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "secret") {
			t.Errorf("响应体泄漏了内部错误: %s", rec.Body.String())
		}
		var p web.Problem
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
			t.Fatalf("响应体不是合法 Problem JSON: %v", err)
		}
		if p.Status != 500 || p.Title != "Internal Server Error" || p.Detail != "" {
			t.Errorf("Problem = %+v", p)
		}

		recs := logs()
		if len(recs) != 1 {
			t.Fatalf("日志条数 = %d, want 1", len(recs))
		}
		m := recs[0]
		if m["level"] != "ERROR" || m["msg"] != "web: handler failed" {
			t.Errorf("level/msg = %v / %v", m["level"], m["msg"])
		}
		if fmt.Sprint(m["error"]) != "secret dsn leaked" {
			t.Errorf("日志 error = %v", m["error"])
		}
		if m["request_id"] != "req-err" || m["method"] != http.MethodGet || m["path"] != "/orders" {
			t.Errorf("日志字段 = %v", m)
		}
	})

	t.Run("custom mapper", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		conflict := errors.New("conflict")
		mapper := func(err error) *web.Problem {
			if errors.Is(err, conflict) {
				return web.Errorf(http.StatusConflict, "already exists")
			}
			return web.DefaultErrorMapper(err)
		}
		h := web.Handle(func(w http.ResponseWriter, r *http.Request) error {
			return fmt.Errorf("order: %w", conflict)
		}, web.WithErrorMapper(mapper), web.WithHandlerLogger(logger))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/orders", nil))
		if rec.Code != http.StatusConflict {
			t.Fatalf("状态码 = %d, want 409 (%s)", rec.Code, rec.Body.String())
		}
		if recs := logs(); len(recs) != 0 {
			t.Errorf("4xx 不应记 Error 日志: %v", recs)
		}
	})

	t.Run("mapper returning nil becomes 500", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		h := web.Handle(func(w http.ResponseWriter, r *http.Request) error {
			return errors.New("x")
		}, web.WithErrorMapper(func(error) *web.Problem { return nil }), web.WithHandlerLogger(logger))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("状态码 = %d, want 500", rec.Code)
		}
		if recs := logs(); len(recs) != 1 {
			t.Errorf("日志条数 = %d, want 1", len(recs))
		}
	})

	t.Run("nil handler", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		h := web.Handle(nil, web.WithHandlerLogger(logger))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("状态码 = %d, want 500", rec.Code)
		}
		recs := logs()
		if len(recs) != 1 || !strings.Contains(fmt.Sprint(recs[0]["error"]), "nil Handler") {
			t.Errorf("日志 = %v", recs)
		}
	})

	t.Run("error after response started cannot rewrite response", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		h := web.Handle(func(w http.ResponseWriter, r *http.Request) error {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte("ok"))
			return errors.New("late failure")
		}, web.WithHandlerLogger(logger))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusAccepted || rec.Body.String() != "ok" {
			t.Errorf("响应 = %d %q，不应被改写", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "" {
			t.Errorf("不应再写 Content-Type，得到 %q", ct)
		}
		recs := logs()
		if len(recs) != 1 || recs[0]["msg"] != "web: handler failed" {
			t.Errorf("日志 = %v", recs)
		}
	})

	t.Run("nil options are ignored", func(t *testing.T) {
		logger, logs := newLogCapture(t)
		h := web.Handle(func(w http.ResponseWriter, r *http.Request) error {
			return web.Errorf(http.StatusBadRequest, "bad")
		}, nil, web.WithErrorMapper(nil), web.WithHandlerLogger(logger), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("状态码 = %d, want 400", rec.Code)
		}
		if recs := logs(); len(recs) != 0 {
			t.Errorf("4xx 不应记 Error 日志: %v", recs)
		}
	})
}

func TestChain_FullStack(t *testing.T) {
	logger, logs := newLogCapture(t)
	mux := http.NewServeMux()
	mux.Handle("GET /ok", web.Handle(func(w http.ResponseWriter, r *http.Request) error {
		return web.JSON(w, http.StatusOK, map[string]string{"request_id": web.RequestIDFromContext(r.Context())})
	}, web.WithHandlerLogger(logger)))
	mux.Handle("GET /panic", web.Handle(func(w http.ResponseWriter, r *http.Request) error {
		panic("kaboom")
	}, web.WithHandlerLogger(logger)))

	h := web.Chain(mux,
		web.RequestID(),
		web.AccessLog(logger),
		web.Recover(logger),
		web.MaxBody(1<<20),
		web.Timeout(time.Second),
	)

	req := httptest.NewRequest(http.MethodGet, "/ok", nil)
	req.Header.Set("X-Request-Id", "req-abc")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-Request-Id") != "req-abc" {
		t.Fatalf("ok 响应 = %d, X-Request-Id=%q", rec.Code, rec.Header().Get("X-Request-Id"))
	}
	var okBody map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &okBody); err != nil {
		t.Fatalf("ok 响应体不是合法 JSON: %v", err)
	}
	if okBody["request_id"] != "req-abc" {
		t.Errorf("handler 读到的 request_id = %q", okBody["request_id"])
	}
	recs := logs()
	if len(recs) != 1 || recs[0]["status"] != float64(200) || recs[0]["request_id"] != "req-abc" {
		t.Fatalf("ok 访问日志 = %v", recs)
	}

	req = httptest.NewRequest(http.MethodGet, "/panic", nil)
	req.Header.Set("X-Request-Id", "req-panic")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("panic 状态码 = %d, want 500", rec.Code)
	}
	var p web.Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil || p.Status != 500 {
		t.Fatalf("panic 响应体 = %s", rec.Body.String())
	}
	recs = logs()
	if len(recs) != 3 {
		t.Fatalf("日志条数 = %d, want 3: %v", len(recs), recs)
	}
	if recs[1]["msg"] != "web: panic recovered" || recs[2]["msg"] != "web: request" || recs[2]["status"] != float64(500) {
		t.Errorf("panic 相关日志 = %v", recs[1:])
	}
	if recs[1]["request_id"] != "req-panic" || recs[2]["request_id"] != "req-panic" {
		t.Errorf("request_id = %v / %v", recs[1]["request_id"], recs[2]["request_id"])
	}
}
