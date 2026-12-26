// Package grpc 把 google.golang.org/grpc 的 *grpc.Server 适配为 igniti.Unit。
//
// 包名就是 grpc，与官方包 google.golang.org/grpc 同名：同一文件同时 import 两者时，
// 请给本包起别名（如 ignitigrpc ".../contrib/grpc"），包内用 grpc 原样引用官方包。
//
// 不 import igniti：返回的 Unit 有 Run/Shutdown 两个方法，天然满足 igniti.Unit。
package grpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
)

// Unit 是满足 igniti.Unit 的 gRPC 服务单元。
type Unit struct {
	srv *grpc.Server
	ln  net.Listener

	stopping atomic.Bool

	stopOnce sync.Once
	stopDone chan struct{}
	stopMu   sync.Mutex
	stopErr  error
}

// New 返回一个 gRPC 服务单元。
//
// ln 必须在调用之前 net.Listen 好（端口冲突当场报错，ln.Addr() 立即可知）。
// srv 的 service 注册也必须在此之前完成（gRPC Serve 之后不允许再 RegisterService）。
func New(srv *grpc.Server, ln net.Listener) *Unit {
	return &Unit{srv: srv, ln: ln, stopDone: make(chan struct{})}
}

// Run 阻塞 Serve。被 Shutdown 关闭后返回 nil（grpc.ErrServerStopped 归一化）。
func (u *Unit) Run(ctx context.Context) error {
	if u.srv == nil || u.ln == nil {
		return errors.New("grpc: server and listener are required")
	}
	err := u.srv.Serve(u.ln)
	if err == nil || errors.Is(err, grpc.ErrServerStopped) || u.stopping.Load() {
		return nil
	}
	return fmt.Errorf("grpc: serve: %w", err)
}

// Shutdown 优雅关停：先 GracefulStop（停止接新请求、等在途完成），
// ctx 预算耗尽时强制 Stop 断开剩余连接并返回包含 ctx.Err() 的错误。
//
// 首次调用 Shutdown 的 ctx 决定优雅等待预算；并发或重复调用是幂等的，
// 会等待同一次关闭完成（或在各自 ctx 取消时返回）。
func (u *Unit) Shutdown(ctx context.Context) error {
	if u.srv == nil {
		return nil
	}
	u.stopOnce.Do(func() {
		go u.doStop(ctx)
	})

	select {
	case <-u.stopDone:
		u.stopMu.Lock()
		err := u.stopErr
		u.stopMu.Unlock()
		return err
	case <-ctx.Done():
		return fmt.Errorf("grpc: shutdown: %w", ctx.Err())
	}
}

func (u *Unit) doStop(ctx context.Context) {
	defer close(u.stopDone)
	u.stopping.Store(true)

	gracefulDone := make(chan struct{})
	go func() {
		defer close(gracefulDone)
		u.srv.GracefulStop() // 官方库支持 GracefulStop 与 Stop 并发调用（Stop 强制兜底）
	}()

	select {
	case <-gracefulDone:
		return
	case <-ctx.Done():
		u.srv.Stop() // 预算耗尽，强制断开
		<-gracefulDone
		u.stopMu.Lock()
		u.stopErr = fmt.Errorf("grpc: shutdown: %w", ctx.Err())
		u.stopMu.Unlock()
	}
}
