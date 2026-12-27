package web

import (
	"fmt"
	"net/http"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/builtin/health"
)

// 默认服务器超时：ReadHeaderTimeout 只约束请求头读取（防 Slowloris），
// IdleTimeout 约束 keep-alive 空闲时长。ReadTimeout / WriteTimeout 默认保持 0（不限制），
// 避免误伤大文件上传、流式响应；需要时用 WithReadTimeout / WithWriteTimeout 显式开启。
const (
	DefaultReadHeaderTimeout = 10 * time.Second
	DefaultIdleTimeout       = 120 * time.Second
)

// ServerOption 配置 NewServer 返回的 *http.Server（直接操作标准库字段，零私有结构）。
type ServerOption func(*http.Server)

// WithReadHeaderTimeout 设置读取请求头的超时。
// 0 = 关闭该超时（net/http 语义，合法）；负数非法，NewServer 构造期返回错误。
func WithReadHeaderTimeout(d time.Duration) ServerOption {
	return func(s *http.Server) {
		s.ReadHeaderTimeout = d
	}
}

// WithReadTimeout 设置读取整个请求（含请求体）的超时。
// 0 = 关闭该超时（net/http 语义，合法）；负数非法，NewServer 构造期返回错误。
func WithReadTimeout(d time.Duration) ServerOption {
	return func(s *http.Server) {
		s.ReadTimeout = d
	}
}

// WithWriteTimeout 设置写响应的超时。
// 0 = 关闭该超时（net/http 语义，合法）；负数非法，NewServer 构造期返回错误。
func WithWriteTimeout(d time.Duration) ServerOption {
	return func(s *http.Server) {
		s.WriteTimeout = d
	}
}

// WithIdleTimeout 设置 keep-alive 空闲超时。
// 0 = 关闭该超时（net/http 语义，合法）；负数非法，NewServer 构造期返回错误。
func WithIdleTimeout(d time.Duration) ServerOption {
	return func(s *http.Server) {
		s.IdleTimeout = d
	}
}

// NewServer 返回带安全默认值的 *http.Server：
//   - Handler = handler；handler 为 nil 时使用 http.NotFoundHandler()（不落回 http.DefaultServeMux）；
//   - ReadHeaderTimeout = DefaultReadHeaderTimeout（10s）；
//   - IdleTimeout = DefaultIdleTimeout（120s）；
//   - ReadTimeout / WriteTimeout 默认 0（不限制）；
//   - 四个超时选项均为 0 = 关闭该超时（net/http 语义，合法）；负数非法，构造期返回错误、不忽略不钳制。
//
// 返回的仍是标准 *http.Server，继续用 net.Listen 提前绑定端口 + contrib/builtin/http 的 New(srv, ln)
// 交给 igniti.Run 管理生命周期；本函数不启动服务、不读环境变量、不设 Addr。
func NewServer(handler http.Handler, opts ...ServerOption) (*http.Server, error) {
	if handler == nil {
		handler = http.NotFoundHandler()
	}
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: DefaultReadHeaderTimeout,
		IdleTimeout:       DefaultIdleTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(srv)
		}
	}
	if srv.ReadHeaderTimeout < 0 {
		return nil, fmt.Errorf("web: read header timeout must not be negative, got %s", srv.ReadHeaderTimeout)
	}
	if srv.ReadTimeout < 0 {
		return nil, fmt.Errorf("web: read timeout must not be negative, got %s", srv.ReadTimeout)
	}
	if srv.WriteTimeout < 0 {
		return nil, fmt.Errorf("web: write timeout must not be negative, got %s", srv.WriteTimeout)
	}
	if srv.IdleTimeout < 0 {
		return nil, fmt.Errorf("web: idle timeout must not be negative, got %s", srv.IdleTimeout)
	}
	return srv, nil
}

// 健康探针默认路径，由 MountHealth 注册。
const (
	LivenessPath  = "/healthz/live"
	ReadinessPath = "/healthz/ready"
)

// MountHealth 在 mux 上显式挂载两个探针（GET pattern，HEAD 也匹配）：
//   - GET LivenessPath  → health.LivenessHandler(h)
//   - GET ReadinessPath → health.ReadinessHandler(h)（默认 2s 检查预算）
//
// 需要自定义路径或检查预算时直接调用 contrib/builtin/health 的两个 Handler 自行注册。
// mux 或 h 为 nil 会在调用时 panic（装配期尽快暴露错误）；
// ReadinessHandler 构造失败同样 panic（默认选项下不可能失败，这里只为满足其错误返回）。
func MountHealth(mux *http.ServeMux, h *igniti.Health) {
	if mux == nil {
		panic("web: MountHealth requires a non-nil *http.ServeMux")
	}
	if h == nil {
		panic("web: MountHealth requires a non-nil *igniti.Health")
	}
	ready, err := health.ReadinessHandler(h)
	if err != nil {
		panic(fmt.Sprintf("web: MountHealth: %v", err)) // 装配期尽快暴露错误
	}
	mux.Handle("GET "+LivenessPath, health.LivenessHandler(h))
	mux.Handle("GET "+ReadinessPath, ready)
}
