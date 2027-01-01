// Package webstarter 是 contrib/web 的 starter：声明之后由装配层按配置监听端口、挂健康探针、
// 装中间件链，把 HTTP 服务登记成一个名为 http 的 unit。
//
// 配置段是应用配置里类型为 Config 的那一个字段（装配层按类型找到它，应用不必指出它在哪），
// 习惯上放在 orbit.server.http：
//
//	type Server struct {
//	    HTTP webstarter.Config `yaml:"http"`
//	}
//
//	http:
//	  addr: ":8080"                   # 默认 127.0.0.1:8080；可被环境变量 ORBIT_SERVER_HTTP_ADDR 覆盖
//	  middlewares:                    # 默认 request_id → access_log → recover；显式写 [] 表示一个都不装
//	    - request_id: true
//	    - access_log: true
//	    - recover: true
//	    - max_body: {limit: 1048576}
//	    - timeout: {duration: 10s}
//	  read_header_timeout: 10s
//	  read_timeout: 0s
//	  write_timeout: 0s
//	  idle_timeout: 120s
//
// 用法只有两步：声明 starter，取它的产物挂路由。
//
//	boot, abort, err := start.New(ctx, cfg, start.With(webstarter.Starter))
//	if err != nil {
//	    return err // 端口被占、配置非法都在这里报，不会拖到 Run
//	}
//	defer abort()
//	webstarter.Starter.Get(boot).Handle("GET /orders", orders)
//	return boot.Run()
//
// 用 Google Wire 时业务 provider 产出根 http.Handler，经 Provide 交给 starter：它先挂健康探针、
// 再把业务 handler 挂到 /。
//
// 两种给法下健康探针都在 GET /healthz/live 与 GET /healthz/ready，整棵路由树都过中间件链；
// 日志器取装配层的（start.Config.Logging），readiness 的检查预算取 orbit.health.check_timeout。
package webstarter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	orbithealth "github.com/deeplooplabs/orbit/contrib/builtin/health"
	orbithttp "github.com/deeplooplabs/orbit/contrib/builtin/http"
	"github.com/deeplooplabs/orbit/contrib/start"
	"github.com/deeplooplabs/orbit/contrib/web"
)

// DefaultAddr 是 addr 留空时的监听地址：只绑回环，容器里需要对外暴露时显式写 0.0.0.0:8080。
const DefaultAddr = "127.0.0.1:8080"

// Config 是 HTTP 服务的配置段（orbit.server.http）。
//
// 时长字段零值 = contrib/web 的默认值（ReadHeaderTimeout 10s、IdleTimeout 120s、
// ReadTimeout / WriteTimeout 不限制），负数在 Build 时报错。
type Config struct {
	// Addr 是监听地址；留空取 DefaultAddr。
	Addr string `yaml:"addr" json:"addr" env:"ORBIT_SERVER_HTTP_ADDR"`
	// Middlewares 是中间件链，按书写顺序包裹：排在前面的最外层、最先执行。
	// 不写这个键用默认链（request_id → access_log → recover）；显式写 [] 表示一个都不装。
	Middlewares []Middleware `yaml:"middlewares" json:"middlewares"`
	// ReadHeaderTimeout 是读取请求头的超时。
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout" json:"read_header_timeout"`
	// ReadTimeout 是读取整个请求（含请求体）的超时。
	ReadTimeout time.Duration `yaml:"read_timeout" json:"read_timeout"`
	// WriteTimeout 是写响应的超时。
	WriteTimeout time.Duration `yaml:"write_timeout" json:"write_timeout"`
	// IdleTimeout 是 keep-alive 空闲超时。
	IdleTimeout time.Duration `yaml:"idle_timeout" json:"idle_timeout"`
}

// Middleware 是中间件链里的一项：恰好填一个字段。
type Middleware struct {
	// RequestID 给每个请求注入 request_id 并回写响应头（web.RequestID）。
	RequestID bool `yaml:"request_id" json:"request_id"`
	// AccessLog 记访问日志（web.AccessLog）。
	AccessLog bool `yaml:"access_log" json:"access_log"`
	// Recover 把 handler 的 panic 转成 500（web.Recover）。
	Recover bool `yaml:"recover" json:"recover"`
	// MaxBody 限制请求体大小（web.MaxBody）。
	MaxBody *MaxBodyConfig `yaml:"max_body" json:"max_body"`
	// Timeout 给请求处理设时限（web.Timeout；流式路由不要全局套，见其文档）。
	Timeout *TimeoutConfig `yaml:"timeout" json:"timeout"`
}

// MaxBodyConfig 是 max_body 项的参数。
type MaxBodyConfig struct {
	// Limit 是请求体上限（字节），必须为正。
	Limit int64 `yaml:"limit" json:"limit"`
}

// TimeoutConfig 是 timeout 项的参数。
type TimeoutConfig struct {
	// Duration 是请求处理时限，必须为正。
	Duration time.Duration `yaml:"duration" json:"duration"`
}

// defaultMiddlewares 是 middlewares 不写时的默认链。
var defaultMiddlewares = []Middleware{{RequestID: true}, {AccessLog: true}, {Recover: true}}

// Starter 是 HTTP 服务的 starter：名字是 web，配置段是应用配置里类型为 Config 的字段，产物是 *Server。
// 传给 start.With 声明它；要产物时用 Starter.Get。
var Starter = start.NewStarter("web", newServer, (*Server).Build)

// newServer 是 starter 的构造函数：只存配置、建路由器，不监听、不校验（两件事都在 Build 里）。
func newServer(cfg Config) *Server { return &Server{cfg: cfg, mux: http.NewServeMux()} }

// Option 定制 starter 的产物，在 Build 之前作用在 *Server 上：经 Starter.With 带上。
type Option func(*Server)

// WithHandler 指定根 handler：Build 时先挂健康探针，再把它挂到 /。
// 手工装配不需要它——直接用 Handle 在 Mux() 上注册路由。
func WithHandler(h http.Handler) Option {
	return func(s *Server) { s.handler = h }
}

// Server 是 HTTP 服务的 starter 产物，Build 之后也是取监听地址、注册路由的入口。
// 它由装配层构造，经 Starter.Get（或 Provide）拿到。
type Server struct {
	cfg     Config
	handler http.Handler
	mux     *http.ServeMux

	addr string       // Build 之后：实际监听地址
	srv  *http.Server // Build 之后：交给 unit 的标准库 server
}

// Build 是 starter 的装配步骤：校验配置 → 监听 → 挂探针与路由 → 装中间件链 → 登记名为 http 的 unit。
// 端口冲突、配置非法都在这里同步报错，由装配层原样归到 starter 名下。
func (s *Server) Build(ctx context.Context, b start.Builder) error {
	mws, names, err := s.cfg.middlewares(b.Logger())
	if err != nil {
		return err
	}
	serverOpts, err := s.cfg.serverOptions()
	if err != nil {
		return err
	}

	addr := s.cfg.Addr
	if addr == "" {
		addr = DefaultAddr
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("webstarter: listen %s: %w", addr, err)
	}
	s.addr = ln.Addr().String()
	// 资源一建好就登记：之后的步骤再失败，由 Abort 逆序关掉它。
	if err := b.Closer(&listenerCloser{ln: ln}); err != nil {
		_ = ln.Close()
		return err
	}

	// 探针：readiness 的检查预算取 orbit.health.check_timeout（0 = 探针自己的默认值）。
	h := b.Health()
	var readyOpts []orbithealth.Option
	if d := b.Config().Health.CheckTimeout; d > 0 {
		readyOpts = append(readyOpts, orbithealth.WithCheckTimeout(d))
	}
	ready, err := orbithealth.ReadinessHandler(h, readyOpts...)
	if err != nil {
		return fmt.Errorf("webstarter: readiness handler: %w", err)
	}
	s.mux.Handle("GET "+web.ReadinessPath, ready)
	s.mux.Handle("GET "+web.LivenessPath, orbithealth.LivenessHandler(h))
	if s.handler != nil {
		s.mux.Handle("/", s.handler)
	}

	srv, err := web.NewServer(web.Chain(s.mux, mws...), serverOpts...)
	if err != nil {
		return fmt.Errorf("webstarter: %w", err)
	}
	s.srv = srv
	if err := b.Unit("http", orbithttp.New(srv, ln)); err != nil {
		return err
	}
	b.Logger().Debug("webstarter: listening", "addr", s.addr, "middlewares", names)
	return nil
}

// Addr 返回实际监听地址（Build 之后才有值）；端口写 0 时从这里拿实际端口。
func (s *Server) Addr() string { return s.addr }

// Mux 返回 starter 的路由器：手工装配在它上面注册业务路由，Build 之前就可以调。
// 探针在 Build 时挂上去；用了 WithHandler 时根 handler 占着 /。
func (s *Server) Mux() *http.ServeMux { return s.mux }

// Handle 是 Mux().Handle 的简写。
func (s *Server) Handle(pattern string, h http.Handler) { s.mux.Handle(pattern, h) }

// Provide 是 Wire 的 provider：启用 starter，产出 *Server。handler 是业务产出的根 http.Handler
// （通常是业务自己的 mux），经 WithHandler 挂到 /。
//
// 用了 Provide 就不要再把 Starter 声明进 start.With：定制只在第一次启用时生效，两处都写会报错。
func Provide(b *start.Bootstrap, handler http.Handler) (*Server, error) {
	return Starter.With(WithHandler(handler)).Enable(b)
}

// middlewares 校验并构造中间件链，同时返回各项的名字（日志用）。
func (c Config) middlewares(logger *slog.Logger) ([]web.Middleware, []string, error) {
	entries := c.Middlewares
	if entries == nil {
		entries = defaultMiddlewares
	}
	mws := make([]web.Middleware, 0, len(entries))
	names := make([]string, 0, len(entries))
	for i, entry := range entries {
		mw, name, err := entry.middleware(logger)
		if err != nil {
			return nil, nil, fmt.Errorf("webstarter: middlewares[%d]: %w", i, err)
		}
		mws = append(mws, mw)
		names = append(names, name)
	}
	return mws, names, nil
}

func (m Middleware) middleware(logger *slog.Logger) (web.Middleware, string, error) {
	var (
		mws  []web.Middleware
		name string
	)
	add := func(mw web.Middleware, n string) {
		mws = append(mws, mw)
		name = n
	}
	if m.RequestID {
		add(web.RequestID(), "request_id")
	}
	if m.AccessLog {
		add(web.AccessLog(logger), "access_log")
	}
	if m.Recover {
		add(web.Recover(logger), "recover")
	}
	if m.MaxBody != nil {
		if m.MaxBody.Limit <= 0 {
			return nil, "", fmt.Errorf("max_body: limit must be positive, got %d", m.MaxBody.Limit)
		}
		add(web.MaxBody(m.MaxBody.Limit), "max_body")
	}
	if m.Timeout != nil {
		if m.Timeout.Duration <= 0 {
			return nil, "", fmt.Errorf("timeout: duration must be positive, got %s", m.Timeout.Duration)
		}
		add(web.Timeout(m.Timeout.Duration), "timeout")
	}
	if len(mws) != 1 {
		return nil, "", errors.New("exactly one field must be set (request_id, access_log, recover, max_body, timeout)")
	}
	return mws[0], name, nil
}

// serverOptions 把四个超时翻译成 web.ServerOption；零值不传，取 web.NewServer 的默认值。
func (c Config) serverOptions() ([]web.ServerOption, error) {
	fields := []struct {
		name string
		d    time.Duration
		opt  func(time.Duration) web.ServerOption
	}{
		{"read_header_timeout", c.ReadHeaderTimeout, web.WithReadHeaderTimeout},
		{"read_timeout", c.ReadTimeout, web.WithReadTimeout},
		{"write_timeout", c.WriteTimeout, web.WithWriteTimeout},
		{"idle_timeout", c.IdleTimeout, web.WithIdleTimeout},
	}
	var opts []web.ServerOption
	for _, f := range fields {
		if f.d < 0 {
			return nil, fmt.Errorf("webstarter: %s must not be negative, got %s", f.name, f.d)
		}
		if f.d > 0 {
			opts = append(opts, f.opt(f.d))
		}
	}
	return opts, nil
}

// listenerCloser 关掉监听器。Serve 返回时标准库已经关过它，再关只会拿到 net.ErrClosed，视为成功；
// Run 没走到 Serve 就结束（启动前取消、装配失败回滚）时由它负责关。
type listenerCloser struct{ ln net.Listener }

func (c *listenerCloser) String() string { return "http listener " + c.ln.Addr().String() }

func (c *listenerCloser) Close(context.Context) error {
	if err := c.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}
