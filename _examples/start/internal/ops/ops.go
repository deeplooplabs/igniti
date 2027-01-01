// Package ops 是独立运维端口上的调试端点：/version、/loglevel、/debug/pprof。
//
// orbit 没有为它提供现成的 starter，所以这里手写一个：包里声明一个 Starter 变量（start.NewStarter），
// 产物的 Build 方法里建资源、把 closer 与 unit 登记进 Builder。给任何模块补一个 starter 就是这个样子，
// 装配层不需要为此改一行。声明之后与官方 starter 用法一致：手工装配是 start.With(ops.Starter)，Wire 是 ops.Provide。
package ops

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/deeplooplabs/orbit/contrib/builtin/debug"
	orbithttp "github.com/deeplooplabs/orbit/contrib/builtin/http"
	"github.com/deeplooplabs/orbit/contrib/start"
	"github.com/deeplooplabs/orbit/contrib/web"
)

// DefaultAddr 是 addr 留空时的监听地址。
const DefaultAddr = "127.0.0.1:19096"

// Config 是运维端口的配置段。
type Config struct {
	// Addr 是监听地址；留空取 DefaultAddr。只绑回环：运维端口不对外暴露。
	Addr string `yaml:"addr" env:"EX_START_OPS_ADDR"`
}

// Starter 是运维端口的 starter：名字是 ops，配置段是应用配置里类型为 Config 的字段，产物是 *Server。
var Starter = start.NewStarter("ops", newServer, (*Server).Build)

// Server 是运维端口的 starter 产物，Build 之后 Addr 可用。
type Server struct {
	cfg  Config
	addr string // Build 之后：实际监听地址
}

// newServer 是 starter 的构造函数：只存配置，不监听（监听在 Build 里）。
func newServer(cfg Config) *Server { return &Server{cfg: cfg} }

// Build 是 starter 的装配步骤：监听 → 登记关闭 → 登记名为 ops 的 unit。端口冲突在这里同步报错。
func (s *Server) Build(ctx context.Context, b start.Builder) error {
	addr := s.cfg.Addr
	if addr == "" {
		addr = DefaultAddr
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("ops: listen %s: %w", addr, err)
	}
	// 资源一建好就登记：之后的 starter 再失败，Bootstrap 回滚时会关掉它。
	if err := b.Closer(&listenerCloser{ln: ln}); err != nil {
		_ = ln.Close()
		return err
	}
	// /loglevel 读写的级别取装配层的 LevelVar（Builder.LevelVar）：它就是应用日志的级别，
	// 不必再从外面传一个 LevelVar 进来。debug.New 把路由挂在独立的 mux 上，不碰 http.DefaultServeMux。
	// 运维 mux 不套 web.Timeout：pprof 的 trace 是流式响应，超时中间件会缓冲整个响应。
	srv, err := web.NewServer(debug.New(debug.WithLevelVar(b.LevelVar())), web.WithReadHeaderTimeout(5*time.Second))
	if err != nil {
		return fmt.Errorf("ops: %w", err)
	}
	s.addr = ln.Addr().String()
	if err := b.Unit("ops", orbithttp.New(srv, ln)); err != nil {
		return err
	}
	b.Logger().Debug("ops: listening", "addr", s.addr)
	return nil
}

// Addr 返回实际监听地址（Build 之后才有值）。
func (s *Server) Addr() string { return s.addr }

// Provide 是 Wire 的 provider：启用 starter，与官方 starter 的 Provide 同形。
func Provide(b *start.Bootstrap) (*Server, error) {
	return Starter.Enable(b)
}

// listenerCloser 关掉监听器。Serve 返回时标准库已经关过它，再关只会拿到 net.ErrClosed，视为成功；
// Run 没走到 Serve 就结束（装配失败回滚、启动前取消）时由它负责关。
type listenerCloser struct{ ln net.Listener }

// String 是收尾报错里认得出这一项的名字。
func (c *listenerCloser) String() string { return "ops listener " + c.ln.Addr().String() }

func (c *listenerCloser) Close(context.Context) error {
	if err := c.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}
