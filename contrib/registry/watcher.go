package registry

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// WatcherBase 是推送式 watcher 的共享骨架（泛型化元素类型，供 Resolver
// 订阅与外部 Discovery 实现复用）：首次 Next 的语义由生产者注入，之后
// 阻塞于推送 / ctx 取消 / Close 三路；推送为「缓冲 1 最新替换」（慢消费者
// 不排队陈旧快照）；Close 幂等，并在首次关闭时执行注销钩子。
//
// 生产者典型用法：
//
//	type myWatcher struct {
//	    *registry.WatcherBase[registry.Instance]
//	    // 后端引用与索引状态
//	}
//	func (w *myWatcher) Next(ctx context.Context) ([]registry.Instance, error) {
//	    return w.WatcherBase.Next(ctx, w.firstSnapshot)
//	}
type WatcherBase[T any] struct {
	ctx    context.Context // 生命周期 ctx（如 Resolver 的），取消即会话终结
	ch     chan []T
	done   chan struct{}
	once   sync.Once
	first  atomic.Bool
	onStop func()
}

// NewWatcherBase 创建骨架：ctx 取消让阻塞中的 Next 返回 ctx.Err()；
// onStop 在首次 Close 时执行（可为 nil；不得在 onStop 内再调 Close）。
func NewWatcherBase[T any](ctx context.Context, onStop func()) *WatcherBase[T] {
	c := &WatcherBase[T]{
		ctx:    ctx,
		ch:     make(chan []T, 1),
		done:   make(chan struct{}),
		onStop: onStop,
	}
	c.first.Store(true)
	return c
}

// Next 实现 Watcher.Next：首次调用执行 first（生产者在此完成「取快照 +
// 排空积压通知」的原子序列；first 为 nil 时直接进入等待，依赖预推的首
// 快照），之后阻塞至下一次 Push、ctx 取消或 Close。ctx 是调用方预算，
// 取消返回 ctx.Err()；生命周期 ctx（构造时注入）取消同样唤醒。停止/
// 取消是权威裁决：先于挂起推送返回（Close 之后不交付任何快照）。
func (c *WatcherBase[T]) Next(ctx context.Context, first func() ([]T, error)) ([]T, error) {
	if c.first.CompareAndSwap(true, false) && first != nil {
		if err := c.stopErr(ctx); err != nil {
			return nil, err
		}
		snap, err := first()
		if err != nil {
			return nil, err
		}
		// first 执行期间发生停止：同样以停止为准（丢弃快照）。
		if err := c.stopErr(ctx); err != nil {
			return nil, err
		}
		return snap, nil
	}
	return c.Receive(ctx)
}

// Receive 阻塞等待下一次推送 / ctx 取消 / Close（首次快照逻辑内部需要
// 等待时复用）。停止/取消优先于挂起推送。
func (c *WatcherBase[T]) Receive(ctx context.Context) ([]T, error) {
	if err := c.stopErr(ctx); err != nil {
		return nil, err
	}
	select {
	case snap := <-c.ch:
		// 与停止/取消交错：丢弃快照，以停止/取消结果为准。
		if err := c.stopErr(ctx); err != nil {
			return nil, err
		}
		return snap, nil
	case <-c.ctx.Done():
		return nil, c.ctx.Err()
	case <-c.done:
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// stopErr 返回停止（done 已关闭，优先）或 ctx 取消错误；均未发生返回 nil。
// 生命周期 ctx 先于调用方 ctx 裁决。
func (c *WatcherBase[T]) stopErr(ctx context.Context) error {
	select {
	case <-c.done:
		return ErrClosed
	default:
	}
	select {
	case <-c.ctx.Done():
		return c.ctx.Err()
	default:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	return nil
}

// Push 推送最新快照：缓冲 1，满时以新值替换旧值（合并陈旧推送）。
func (c *WatcherBase[T]) Push(snap []T) {
	select {
	case c.ch <- snap:
		return
	default:
	}
	// 排空旧值后重试；两次 select 的交错只会丢弃更旧的值，不会阻塞。
	select {
	case <-c.ch:
	default:
	}
	select {
	case c.ch <- snap:
	default:
	}
}

// Drain 排空尚未消费的推送（生产者首次快照去重时使用）。
func (c *WatcherBase[T]) Drain() {
	select {
	case <-c.ch:
	default:
	}
}

// Close 停止骨架：幂等；首次调用执行 onStop（注销钩子）并 close(done)。
func (c *WatcherBase[T]) Close() error {
	c.once.Do(func() {
		if c.onStop != nil {
			c.onStop()
		}
		close(c.done)
	})
	return nil
}

// Done 在 Close 之后关闭（生产者 loop 的退出信号）。
func (c *WatcherBase[T]) Done() <-chan struct{} { return c.done }

// Ctx 返回创建时的生命周期 ctx（生产者 loop 使用）。
func (c *WatcherBase[T]) Ctx() context.Context { return c.ctx }

// canonicalSnapshot 深拷贝并规范化快照：实例按 ID 排序、Endpoints 按
// (protocol,addr) 排序——规范相等与推送内容共用同一形态，消除后端遍历
// 顺序（memory 的 map 随机序）造成的虚假变化。
func canonicalSnapshot(insts []Instance) []Instance {
	out := make([]Instance, len(insts))
	for i, inst := range insts {
		out[i] = cloneInstance(inst)
		slices.SortFunc(out[i].Endpoints, func(a, b Endpoint) int {
			if c := strings.Compare(a.Protocol, b.Protocol); c != 0 {
				return c
			}
			return strings.Compare(a.Addr, b.Addr)
		})
	}
	slices.SortFunc(out, func(a, b Instance) int { return strings.Compare(a.ID, b.ID) })
	return out
}

// snapshotsEqual 是全字段、顺序无关的规范相等判定（输入须为
// canonicalSnapshot 的输出）：实例/Endpoints 已排序，Metadata 用 maps.Equal。
func snapshotsEqual(a, b []Instance) bool {
	return slices.EqualFunc(a, b, func(x, y Instance) bool {
		return x.Name == y.Name && x.ID == y.ID && x.Addr == y.Addr &&
			x.Status == y.Status &&
			slices.Equal(x.Endpoints, y.Endpoints) &&
			maps.Equal(x.Metadata, y.Metadata)
	})
}
