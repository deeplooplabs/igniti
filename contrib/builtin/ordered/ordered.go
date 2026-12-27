// Package ordered 提供"顺序启动"的组合子：把多个 unit 组合成一个 unit。
//
// 绝大多数场景不需要它 —— 端口就绪用提前 net.Listen，依赖就绪用构造期同步等待
// （db.PingContext、broker 握手），启动顺序就是 run() 里的代码顺序。
// 只有"运行期必须等 A 进入某状态再启动 B"才用这个包。
//
// 不 import igniti：Unit 与 igniti.Unit 结构化兼容。
package ordered

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
)

// Unit 与 igniti.Unit 结构化兼容。
type Unit interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

// Ready 是可选接口：实现它的 unit 在进入运行态后关闭返回的 channel。
// 不实现则视为"已调用 Run 即可"。
type Ready interface {
	Ready() <-chan struct{}
}

// Group 把多个 unit 组合成一个：按顺序启动（前一个就绪后才启动下一个），
// 逆序 Shutdown。
//
// 逆序 Shutdown 是串行的，共享框架给的 ctx 预算：
// 前一个 unit 吃光预算会影响后一个（这是"顺序"的代价，文档必须写明）。
type Group struct {
	name  string
	units []Unit

	mu           sync.Mutex
	started      int
	shutdownOnce sync.Once
}

// New 返回一个组合子。units 为空时 Run 直接返回错误。
func New(name string, units ...Unit) *Group {
	return &Group{name: name, units: units}
}

// Run 按顺序启动全部 unit，然后阻塞直到全部 Run 返回。
// 任一子 unit 返回非 nil 时，Group.Run 返回该错误（触发框架关停）；
// 全部返回 nil 时返回 nil。
//
// 子 unit 的 panic 会被 recover 并转成带堆栈的错误返回（对齐核心 safeRun 的语义），
// 不会让组合后的 Group 失去 panic 安全网。
//
// 注意"就绪"与"失败"之间存在窗口：子 unit 宣告就绪之后才失败时，
// 后面的 unit 可能已经启动。Group 只保证错误一定传播、已启动的 unit 一定被逆序 Shutdown。
func (g *Group) Run(ctx context.Context) error {
	if len(g.units) == 0 {
		return fmt.Errorf("ordered: group %q requires at least one unit", g.name)
	}

	results := make([]chan error, len(g.units))
	for i := range results {
		results[i] = make(chan error, 1)
	}

	for i, u := range g.units {
		if err := ctx.Err(); err != nil {
			return g.collect(results[:i], err)
		}

		ch := results[i]
		go func(idx int, u Unit, ch chan error) {
			defer func() {
				if p := recover(); p != nil {
					ch <- fmt.Errorf("ordered: group %q: unit %d panicked: %v\n%s", g.name, idx, p, debug.Stack())
				}
			}()
			ch <- u.Run(ctx)
		}(i, u, ch)
		g.setStarted(i + 1)

		ready, ok := u.(Ready)
		if !ok {
			continue // 未实现 Ready：视为"已调用 Run"
		}

		select {
		case <-ready.Ready():
		case err := <-ch:
			ch <- err // 放回，交给 collect 统一收集
			return g.collect(results[:i+1], nil)
		case <-ctx.Done():
			return g.collect(results[:i+1], ctx.Err())
		}
	}

	return g.collect(results, nil)
}

// Shutdown 逆序关闭已启动的 unit。幂等：首次调用执行逆序 Shutdown 并返回其结果，
// 之后的调用不再执行、直接返回 nil。可在 Run 返回后调用。
// 未启动的 unit 不会被 Shutdown。
func (g *Group) Shutdown(ctx context.Context) error {
	var firstErr error
	g.shutdownOnce.Do(func() {
		g.mu.Lock()
		started := g.started
		g.mu.Unlock()

		var errs []error
		for i := started - 1; i >= 0; i-- {
			if err := g.units[i].Shutdown(ctx); err != nil {
				errs = append(errs, fmt.Errorf("ordered: group %q: unit %d shutdown: %w", g.name, i, err))
			}
		}
		firstErr = errors.Join(errs...)
	})
	return firstErr
}

func (g *Group) setStarted(n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if n > g.started {
		g.started = n
	}
}

// collect 等全部已启动 unit 的 Run 返回，优先返回真实错误，其次返回 abort。
func (g *Group) collect(results []chan error, abort error) error {
	var first error
	for _, ch := range results {
		if err := <-ch; err != nil && first == nil {
			first = err
		}
	}
	if first != nil {
		return first
	}
	return abort
}
