// Package httpx 把标准库 *http.Server 适配为 ignite.Unit。
//
// 不 import ignite：返回的具体类型只要有 Run/Shutdown 两个方法就满足 Unit。
package httpx

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
)

// Server 是满足 ignite.Unit 的 HTTP 服务单元。
type Server struct {
	srv *http.Server
	ln  net.Listener
}

// Unit 返回一个 HTTP 服务单元。
//
// ln 必须在调用之前就 net.Listen 好：端口冲突当场同步报错，
// ln.Addr() 立即可知（注册中心不再需要轮询等待端点）。
func Unit(srv *http.Server, ln net.Listener) *Server {
	return &Server{srv: srv, ln: ln}
}

// Run 阻塞 Serve。被 Shutdown 关闭后返回 nil（http.ErrServerClosed 归一化）。
func (s *Server) Run(ctx context.Context) error {
	if s.srv == nil || s.ln == nil {
		return errors.New("httpx: server and listener are required")
	}
	if err := s.srv.Serve(s.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http serve: %w", err)
	}
	return nil
}

// Shutdown 优雅关闭：停止接收新连接并等待在途请求，预算就是 ctx。
// 预算耗尽时强制断开剩余连接并返回错误。幂等，可在 Run 返回后调用。
func (s *Server) Shutdown(ctx context.Context) error {
	if s.srv == nil {
		return nil
	}
	if err := s.srv.Shutdown(ctx); err != nil {
		_ = s.srv.Close() // 预算耗尽，强制断开
		return fmt.Errorf("http shutdown: %w", err)
	}
	return nil
}
