package ignite

import (
	"context"
	"errors"
	"fmt"
)

// Unit 是应用托管的最小运行单元。
//
// 契约（详见 docs/DESIGN.md §3.1）：
//   - Run 阻塞运行，可在任何时刻返回。返回 nil 表示自然完成，不影响其他 unit；
//     返回非 nil 触发全应用关停。Run 的 ctx 会被框架取消，取消 = 停止接收新工作；
//     想知道"为什么停"用 context.Cause(ctx)。
//   - Shutdown 优雅关闭，恰好被调用一次，可能与 Run 并发，也可能在 Run 已返回之后，
//     必须幂等。Shutdown 的 ctx 永不取消，只带 deadline。
//
// 任何类型只要有这两个方法就能作为 Unit 交给 Run，不需要 import ignite。
type Unit interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

type funcUnit struct {
	run      func(ctx context.Context) error
	shutdown func(ctx context.Context) error
}

func (u *funcUnit) Run(ctx context.Context) error {
	if u.run == nil {
		return errors.New("ignite: unit run func is nil")
	}
	return u.run(ctx)
}

func (u *funcUnit) Shutdown(ctx context.Context) error {
	if u.shutdown == nil {
		return nil
	}
	return u.shutdown(ctx)
}

// UnitFunc 把一个只有运行逻辑的函数适配为 Unit；Shutdown 为 no-op。
func UnitFunc(run func(ctx context.Context) error) Unit {
	return NewUnit(run, nil)
}

// NewUnit 用两个闭包构造 Unit。shutdown 为 nil 时视为 no-op。
func NewUnit(run, shutdown func(ctx context.Context) error) Unit {
	return &funcUnit{run: run, shutdown: shutdown}
}

type namedUnit struct {
	name string
	u    Unit
}

// Named 给 unit 起名，仅用于日志与事件归属，不改变任何契约。
// 只对直接传给 Run 的 unit 生效（被其他包装器再包一层后名字会丢失）。
func Named(name string, u Unit) Unit {
	if u == nil {
		return nil
	}
	return &namedUnit{name: name, u: u}
}

func (n *namedUnit) Run(ctx context.Context) error      { return n.u.Run(ctx) }
func (n *namedUnit) Shutdown(ctx context.Context) error { return n.u.Shutdown(ctx) }

// unitLabel 返回用于日志与事件的 unit 标识：优先用 Named 的名字，否则用序号。
func unitLabel(u Unit, idx int) string {
	if n, ok := u.(*namedUnit); ok && n.name != "" {
		return n.name
	}
	return fmt.Sprintf("#%d", idx)
}
