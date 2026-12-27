package debug_test

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/deeplooplabs/igniti/contrib/builtin/debug"
)

func TestDebug_VersionAndPprof(t *testing.T) {
	h := debug.New(debug.WithVersion("v0.1.0"))
	mux := http.NewServeMux()
	mux.Handle("/ops/", http.StripPrefix("/ops", h))

	// 版本
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ops/version", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"v0.1.0"`) {
		t.Fatalf("version = %d %s", rec.Code, rec.Body.String())
	}

	// pprof 挂在自己的路径前缀下可用（不依赖 DefaultServeMux 的暴露）
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ops/debug/pprof/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("pprof index = %d, want 200", rec.Code)
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ops/debug/pprof/goroutine?debug=1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("pprof goroutine = %d, want 200", rec.Code)
	}

	// 关闭 pprof 后对应路由 404
	hNoPprof := debug.New(debug.WithPprof(false))
	rec = httptest.NewRecorder()
	hNoPprof.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("禁用 pprof 后应 404，得到 %d", rec.Code)
	}
}

func TestDebug_LogLevelDynamic(t *testing.T) {
	lv := new(slog.LevelVar)
	lv.Set(slog.LevelInfo)
	h := debug.New(debug.WithLevelVar(lv))

	// 初始查询
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/loglevel", nil))
	var got map[string]string
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if got["level"] != "info" {
		t.Fatalf("初始 level = %q", got["level"])
	}

	// 合法修改为 debug：真实改变共享 LevelVar（业务 slog 随之生效）
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/loglevel", strings.NewReader(`{"level":"debug"}`)))
	if rec.Code != http.StatusOK || lv.Level() != slog.LevelDebug {
		t.Fatalf("修改 level 失败：code=%d level=%v", rec.Code, lv.Level())
	}

	// query 参数方式
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/loglevel?level=warn", nil))
	if rec.Code != http.StatusOK || lv.Level() != slog.LevelWarn {
		t.Fatalf("query 修改 level 失败：code=%d level=%v", rec.Code, lv.Level())
	}

	// 非法 level → 400 且不改变原值
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/loglevel", strings.NewReader(`{"level":"verbose"}`)))
	if rec.Code != http.StatusBadRequest || lv.Level() != slog.LevelWarn {
		t.Fatalf("非法 level 应 400 且不生效：code=%d level=%v", rec.Code, lv.Level())
	}

	// 拼错 JSON 字段 → 400（DisallowUnknownFields）
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/loglevel", strings.NewReader(`{"lv":"debug"}`)))
	if rec.Code != http.StatusBadRequest || lv.Level() != slog.LevelWarn {
		t.Fatalf("未知 JSON 字段应 400：code=%d", rec.Code)
	}
}
