// Package debug 提供运维端点的现成 Handler：pprof、/loglevel、/version。
//
// 与 lynx debug 的区别：
//   - 不依赖 AppContext.SetLogLevel 或类型断言探测，直接操作标准库 *slog.LevelVar。
//   - 返回一个普通的 http.Handler，挂在哪个端口、哪个路径前缀完全由你决定
//     （独立运维端口就是在 run() 里 net.Listen 后交给一个额外的 HTTP Unit）。
//
// 注意（Go 标准库自身行为）：只要 import "net/http/pprof"，它的 init() 就会向
// http.DefaultServeMux 注册 /debug/pprof/。本包把自己的路由挂在内部独立的 mux 上、
// 不使用 DefaultServeMux，因此只要你**不要对外暴露 http.DefaultServeMux**，就没有泄漏面。
package debug

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/pprof"
	"runtime/debug"
	"strings"

	"log/slog"
)

// Option 配置 Handler。
type Option func(*Handler)

// WithVersion 设置 /version 返回的版本字符串（默认取 Go build info 的主模块版本，取不到则 "unknown"）。
func WithVersion(v string) Option {
	return func(h *Handler) {
		if v != "" {
			h.version = v
		}
	}
}

// WithLevelVar 指定要动态读写的 slog.LevelVar（默认内部新建一个 Info 级别的 LevelVar）。
// 要把 /loglevel 接到业务日志上，把这个 LevelVar 同时传给 slog.HandlerOptions.Level：
//
//	lv := slog.NewLevelVar(slog.LevelInfo)
//	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: lv}))
//	mux.Handle("/debug/", debug.New(debug.WithLevelVar(lv)))
func WithLevelVar(lv *slog.LevelVar) Option {
	return func(h *Handler) {
		if lv != nil {
			h.level = lv
		}
	}
}

// WithPprof 是否开启 /debug/pprof/ 路由（默认开启）。
func WithPprof(enabled bool) Option {
	return func(h *Handler) { h.pprof = enabled }
}

// Handler 是运维 HTTP 端点集合（实现 http.Handler）。
type Handler struct {
	mux     *http.ServeMux
	version string
	level   *slog.LevelVar
	pprof   bool
}

// New 创建运维 Handler。
func New(opts ...Option) *Handler {
	lv := new(slog.LevelVar)
	lv.Set(slog.LevelInfo)
	h := &Handler{
		version: defaultVersion(),
		level:   lv,
		pprof:   true,
	}
	for _, fn := range opts {
		if fn != nil {
			fn(h)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /version", h.handleVersion)
	mux.HandleFunc("GET /loglevel", h.handleGetLogLevel)
	mux.HandleFunc("PUT /loglevel", h.handlePutLogLevel)
	mux.HandleFunc("POST /loglevel", h.handlePutLogLevel) // 兼容只支持 POST 的运维脚本，语义与 PUT 一致

	if h.pprof {
		mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("POST /debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}
	h.mux = mux
	return h
}

// ServeHTTP 实现 http.Handler。
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

// LevelVar 返回本 Handler 读写的 LevelVar（可用于注入业务 slog.HandlerOptions）。
func (h *Handler) LevelVar() *slog.LevelVar { return h.level }

func (h *Handler) handleVersion(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"version": h.version})
}

func (h *Handler) handleGetLogLevel(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"level": levelName(h.level.Level())})
}

func (h *Handler) handlePutLogLevel(w http.ResponseWriter, r *http.Request) {
	lvlStr := strings.TrimSpace(r.URL.Query().Get("level"))
	if lvlStr == "" {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
			return
		}
		if len(body) > 0 {
			var req struct {
				Level string `json:"level"`
			}
			dec := json.NewDecoder(strings.NewReader(string(body)))
			dec.DisallowUnknownFields() // 拼错字段名直接 400，与配置严格校验一致
			if err := dec.Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json: " + err.Error()})
				return
			}
			lvlStr = strings.TrimSpace(req.Level)
		}
	}

	var lv slog.Level
	switch strings.ToLower(lvlStr) {
	case "debug":
		lv = slog.LevelDebug
	case "info":
		lv = slog.LevelInfo
	case "warn", "warning":
		lv = slog.LevelWarn
	case "error":
		lv = slog.LevelError
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "level must be one of debug, info, warn, error"})
		return
	}

	h.level.Set(lv)
	writeJSON(w, http.StatusOK, map[string]string{"level": levelName(lv)})
}

func levelName(lv slog.Level) string {
	return strings.ToLower(lv.String())
}

func defaultVersion() string {
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	return "unknown"
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
