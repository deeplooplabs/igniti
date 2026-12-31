// Package wire 提供 Google Wire 与 igniti 协作的最小胶水。
//
// 原则（与 lynx 的 boot.Bootstrap 根本不同）：
//   - 本包不接管生命周期，不提供 Bootstrap/App 聚合对象，不往框架 Hook 塞 cleanup。
//   - Wire 只负责造依赖：生成的 cleanup 首选在应用 run() 里直接 defer cleanup()
//     （igniti.Run 返回后逆序执行，顺序与构造严格相反）。
//   - 当你想把某个 cleanup 纳入 igniti 的资源关闭阶段（WithClosers，或需要 ctx 预算语义）时，
//     用 Cleanup(fn) 包成 Close(ctx) error：内部带 sync.Once，即使同时 defer 和注册也只执行一次。
//     资源本身就是带 ctx 的 Closer 时直接登记它，不必经过本包。
//
// 典型 provider 模板（写在你的业务仓库，不需要 import 本包也能用）：
//
//	// providers.go —— 普通 Go provider，装配切片用 append 显式拼
//	func provideUnits(srv *http.Server, ln net.Listener, worker *Worker) []igniti.Unit {
//		return []igniti.Unit{
//			igniti.Named("http", ignitihttp.New(srv, ln)),
//			igniti.Named("worker", worker),
//		}
//	}
//
//	// wire.go（//go:build wireinject）—— 注入器除了 units，还要把装配点要用的句柄
//	// （探针的检查对象、closers）交出来：它们必须与 units 出自同一张依赖图。
//	type deps struct {
//		units  []igniti.Unit
//		health *igniti.Health
//		db     *sql.DB
//	}
//
//	func BuildApp(cfg Config, logger *slog.Logger) (*deps, func(), error) {
//		wire.Build(igniti.NewHealth, provideDB, provideListener, provideHTTPServer,
//			provideUnits, wire.Struct(new(deps), "*"))
//		return nil, nil, nil
//	}
//
// 完整的可运行示例见仓库的 _examples/production（DDD/Clean 分层 + Wire 装配）。
package wire

import (
	"context"
	"sync"
)

// Cleanup 把 Wire 生成的 func() cleanup 适配为带 Close(ctx) error 的幂等资源。
// 满足 igniti.Closer（结构化类型，本包不 import igniti）。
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
