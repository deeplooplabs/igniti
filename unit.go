package igniti

import (
	"context"
	"errors"
	"fmt"
)

// Unit 是应用托管的最小运行单元。
//
// 契约（详见 docs/DESIGN.md §3.1）：
//   - Up 阻塞运行，可在任何时刻返回。返回 nil 表示自然完成，不影响其他 unit；
//     返回非 nil 触发全应用关停。Up 的 ctx 会被框架取消，取消 = 停止运行；
//     想知道"为什么停"用 context.Cause(ctx)（失败原因或外部取消原因都会传进来）。
//   - Down 优雅关停：停止接收新工作并等在途完成。框架对每个传给 igniti.Run 的元素
//     恰好调用一次 Down（不要求幂等，但可能与 Up 并发、也可能在 Up 返回之后调用，
//     必须能安全处理这种交错）。Down 的 ctx 永不取消，只带 deadline。
//
// 注意：不要在 units 里重复传入同一个 unit 实例（否则它会被并发 Up 两次、Down 两次）。
// 任何类型只要有 Up/Down 两个方法就能作为 Unit 交给 igniti.Run，不需要 import igniti。
type Unit interface {
	Up(ctx context.Context) error
	Down(ctx context.Context) error
}

type funcUnit struct {
	up   func(ctx context.Context) error
	down func(ctx context.Context) error
}

func (u *funcUnit) Up(ctx context.Context) error {
	if u.up == nil {
		return errors.New("igniti: unit up func is nil")
	}
	return u.up(ctx)
}

func (u *funcUnit) Down(ctx context.Context) error {
	if u.down == nil {
		return nil
	}
	return u.down(ctx)
}

// UnitFunc 把一个只有运行逻辑的函数适配为 Unit；Down 为 no-op。
// 适合在 Up 内通过 ctx 取消 + defer 自行收尾的后台任务。
func UnitFunc(up func(ctx context.Context) error) Unit {
	return NewUnit(up, nil)
}

// NewUnit 用两个闭包构造 Unit。down 为 nil 时视为 no-op。
// 若 up 内部已经在 ctx 取消分支里做了资源清理，down 不要再重复关闭同一资源。
func NewUnit(up, down func(ctx context.Context) error) Unit {
	return &funcUnit{up: up, down: down}
}

type namedUnit struct {
	name string
	u    Unit
}

// Named 给 unit 起名，仅用于日志与事件归属，不改变任何契约。
// 只对直接传给 igniti.Run 的 unit 生效（被其他包装器再包一层后名字会丢失）。
func Named(name string, u Unit) Unit {
	if u == nil {
		return nil
	}
	return &namedUnit{name: name, u: u}
}

func (n *namedUnit) Up(ctx context.Context) error   { return n.u.Up(ctx) }
func (n *namedUnit) Down(ctx context.Context) error { return n.u.Down(ctx) }

// unitLabel 返回用于日志与事件的 unit 标识：优先用 Named 的名字，否则用序号（如 "#0"）。
func unitLabel(u Unit, idx int) string {
	if n, ok := u.(*namedUnit); ok && n.name != "" {
		return n.name
	}
	return fmt.Sprintf("#%d", idx)
}
