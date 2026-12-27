// Package http 把标准库 *http.Server 适配为 igniti.Unit。
//
// 本包名就是 http，与标准库 net/http 同名：在同一个文件里同时 import 两者时，
// 请给其中一个起别名（推荐别名本包，如 ignitihttp ".../contrib/builtin/http"）。
// 包内用 nethttp 别名引用标准库以避免歧义。
//
// 不 import igniti：返回的 Unit 有 Run/Shutdown 两个方法，天然满足 igniti.Unit。
package http

import (
	"context"
	"errors"
	"fmt"
	"net"
	nethttp "net/http"
)

// Unit 是满足 igniti.Unit 的 HTTP 服务单元。
// 类型名叫 Unit 而不是 Server，是为了避免被误认成标准库的 http.Server。
type Unit struct {
	srv *nethttp.Server
	ln  net.Listener
}

// New 返回一个 HTTP 服务单元。
//
// ln 必须在调用之前就 net.Listen 好：端口冲突当场同步报错，
// ln.Addr() 立即可知（注册中心不再需要轮询等待端点）。
func New(srv *nethttp.Server, ln net.Listener) *Unit {
	return &Unit{srv: srv, ln: ln}
}

// Run 阻塞 Serve。被 Shutdown 关闭后返回 nil（http.ErrServerClosed 归一化）。
func (u *Unit) Run(ctx context.Context) error {
	if u.srv == nil || u.ln == nil {
		return errors.New("http: server and listener are required")
	}
	if err := u.srv.Serve(u.ln); err != nil && !errors.Is(err, nethttp.ErrServerClosed) {
		return fmt.Errorf("http: serve: %w", err)
	}
	return nil
}

// Shutdown 优雅关停：停止接收新连接并等待在途请求，预算就是 ctx。
// 预算耗尽时强制断开剩余连接并返回错误。幂等，可在 Run 返回后调用。
func (u *Unit) Shutdown(ctx context.Context) error {
	if u.srv == nil {
		return nil
	}
	if err := u.srv.Shutdown(ctx); err != nil {
		_ = u.srv.Close() // 预算耗尽，强制断开
		return fmt.Errorf("http: shutdown: %w", err)
	}
	return nil
}
