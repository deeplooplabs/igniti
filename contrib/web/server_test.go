package web_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/web"
)

func TestNewServer_DefaultsAndOptions(t *testing.T) {
	srv, err := web.NewServer(nil)
	if err != nil {
		t.Fatalf("NewServer() = %v", err)
	}
	if srv.Handler == nil {
		t.Fatal("nil handler 应替换为 NotFoundHandler，而不是 nil")
	}
	if web.DefaultReadHeaderTimeout != 10*time.Second {
		t.Errorf("DefaultReadHeaderTimeout = %v, want 10s", web.DefaultReadHeaderTimeout)
	}
	if srv.ReadHeaderTimeout != web.DefaultReadHeaderTimeout {
		t.Errorf("ReadHeaderTimeout = %v, want %v", srv.ReadHeaderTimeout, web.DefaultReadHeaderTimeout)
	}
	if web.DefaultIdleTimeout != 120*time.Second {
		t.Errorf("DefaultIdleTimeout = %v, want 120s", web.DefaultIdleTimeout)
	}
	if srv.IdleTimeout != web.DefaultIdleTimeout {
		t.Errorf("IdleTimeout = %v, want %v", srv.IdleTimeout, web.DefaultIdleTimeout)
	}
	if srv.ReadTimeout != 0 || srv.WriteTimeout != 0 {
		t.Errorf("ReadTimeout/WriteTimeout = %v / %v, want 0 / 0", srv.ReadTimeout, srv.WriteTimeout)
	}

	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/anything", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("nil handler 响应状态码 = %d, want 404", rec.Code)
	}

	srv, err = web.NewServer(http.NewServeMux(),
		nil,
		web.WithReadHeaderTimeout(2*time.Second),
		web.WithReadTimeout(3*time.Second),
		web.WithWriteTimeout(4*time.Second),
		web.WithIdleTimeout(5*time.Second),
	)
	if err != nil {
		t.Fatalf("NewServer() = %v", err)
	}
	if srv.ReadHeaderTimeout != 2*time.Second || srv.ReadTimeout != 3*time.Second ||
		srv.WriteTimeout != 4*time.Second || srv.IdleTimeout != 5*time.Second {
		t.Errorf("选项未生效: %v %v %v %v",
			srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}

	// 显式 0 生效：关闭该超时（net/http 语义，合法）。
	srv, err = web.NewServer(http.NewServeMux(),
		web.WithReadHeaderTimeout(0),
		web.WithReadTimeout(0),
		web.WithWriteTimeout(0),
		web.WithIdleTimeout(0),
	)
	if err != nil {
		t.Fatalf("NewServer(全 0) = %v, want nil（0 = 关闭超时，合法）", err)
	}
	if srv.ReadHeaderTimeout != 0 || srv.ReadTimeout != 0 || srv.WriteTimeout != 0 || srv.IdleTimeout != 0 {
		t.Errorf("显式 0 应生效（关闭超时）: %v %v %v %v",
			srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}
}

func TestNewServer_NegativeTimeoutIsError(t *testing.T) {
	cases := []struct {
		name string
		opt  web.ServerOption
		want string
	}{
		{"ReadHeaderTimeout", web.WithReadHeaderTimeout(-time.Second), "web: read header timeout must not be negative, got -1s"},
		{"ReadTimeout", web.WithReadTimeout(-1), "web: read timeout must not be negative, got -1ns"},
		{"WriteTimeout", web.WithWriteTimeout(-time.Millisecond), "web: write timeout must not be negative, got -1ms"},
		{"IdleTimeout", web.WithIdleTimeout(-2 * time.Hour), "web: idle timeout must not be negative, got -2h0m0s"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := web.NewServer(http.NewServeMux(), tc.opt)
			if err == nil {
				t.Fatal("NewServer() = nil error, want 负数报错")
			}
			if srv != nil {
				t.Errorf("错误时 server = %v, want nil", srv)
			}
			if err.Error() != tc.want {
				t.Errorf("err = %q, want %q", err.Error(), tc.want)
			}
		})
	}
}

func TestMountHealth(t *testing.T) {
	mux := http.NewServeMux()
	h := igniti.NewHealth()
	if err := h.Register("db", func(ctx context.Context) error { return nil }); err != nil {
		t.Fatalf("Health.Register() = %v", err)
	}
	web.MountHealth(mux, h)

	// Liveness：恒 200。
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, web.LivenessPath, nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"ok"`) {
		t.Errorf("liveness = %d %s", rec.Code, rec.Body.String())
	}

	// Readiness：还没 Run（StateStarting）→ 503 starting。
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, web.ReadinessPath, nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"status":"starting"`) {
		t.Errorf("readiness(starting) = %d %s", rec.Code, rec.Body.String())
	}

	// 只注册了 GET pattern：POST 返回 405。
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, web.LivenessPath, nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST liveness 状态码 = %d, want 405", rec.Code)
	}
}

func TestMountHealth_NilArgumentsPanic(t *testing.T) {
	mustPanic := func(t *testing.T, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatal("期望 panic")
			}
		}()
		fn()
	}

	mustPanic(t, func() { web.MountHealth(nil, igniti.NewHealth()) })
	mustPanic(t, func() { web.MountHealth(http.NewServeMux(), nil) })
}
