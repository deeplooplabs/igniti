// Package wire 提供 Google Wire 与 ignite 协作的最小胶水。
//
// 原则（与 lynx 的 boot.Bootstrap 根本不同）：
//   - 本包不接管生命周期，不提供 Bootstrap/App 聚合对象，不往框架 Hook 塞 cleanup。
//   - Wire 只负责造依赖：生成的 cleanup 首选在应用 run() 里直接 defer cleanup()
//     （ignite.Run 返回后逆序执行，顺序与构造严格相反）。
//   - 当你想把某个 cleanup 纳入 ignite 的资源关闭阶段（WithClosers，或需要 ctx 预算语义）时，
//     用 Cleanup(fn) 包成 Close(ctx) error：内部带 sync.Once，即使同时 defer 和注册也只执行一次。
//
// 典型 provider 模板（写在你的业务仓库，不需要 import 本包也能用）：
//
//	// providers.go —— 普通 Go provider，装配切片用 append 显式拼
//	func provideUnits(srv *http.Server, ln net.Listener, worker *Worker) []ignite.Unit {
//		return []ignite.Unit{
//			ignite.Named("http", ignitehttp.New(srv, ln)),
//			ignite.Named("worker", worker),
//		}
//	}
//
//	// wire.go（//go:build wireinject）
//	func BuildApp(cfg Config, logger *slog.Logger) ([]ignite.Unit, func(), error) {
//		wire.Build(provideDB, provideListener, provideHTTPServer, provideUnits, ...)
//		return nil, nil, nil
//	}
package wire

import (
	"context"
	"sync"
)

// Cleanup 把 Wire 生成的 func() cleanup 适配为带 Close(ctx) error 的幂等资源。
// 满足 ignite.Closer（结构化类型，本包不 import ignite）。
type Cleanup struct {
	once sync.Once
	fn   func()
}

// NewCleanup 创建幂等的关闭适配器；fn 为 nil 时是安全的空操作。
// 跨多个关闭路径（如 defer 与 WithClosers）只保证调用一次 fn。
func NewCleanup(fn func()) *Cleanup {
	return &Cleanup{fn: fn}
}

// Close 执行一次底层 cleanup（sync.Once 保证至多一次）。
// ctx 参数满足 Closer 接口签名；底层 fn 是同步无 ctx 的（Wire cleanup 的形状）。
func (c *Cleanup) Close(ctx context.Context) error {
	_ = ctx
	if c == nil {
		return nil
	}
	c.once.Do(func() {
		if c.fn != nil {
			c.fn()
		}
	})
	return nil
}
