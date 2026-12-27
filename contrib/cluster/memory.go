package cluster

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
)

// ElectOption 配置 MemoryElector。
type ElectOption func(*MemoryElector)

// WithElectClock 为选举器设置时钟（用于 TTL 过期判断，默认 clock.Real()）。
func WithElectClock(c clock.Clock) ElectOption {
	return func(e *MemoryElector) {
		if c != nil {
			e.clk = c
		}
	}
}

// WithRetryInterval 设置竞争失败后的重试兜底间隔（默认 50ms；正常释放会立即广播唤醒）。
// 0 = 无合法含义；d <= 0 非法，NewMemoryElector 时返回错误。
func WithRetryInterval(d time.Duration) ElectOption {
	return func(e *MemoryElector) {
		e.retry = d
	}
}

// MemoryElector 是进程内的 Elector 实现（实现 TTL 与 fencing token），
// 用于单进程多角色演示、测试，以及本地开发；**不跨进程共享**。
type MemoryElector struct {
	mu    sync.Mutex
	clk   clock.Clock
	retry time.Duration
	seq   uint64
	holds map[string]*memLease
	// changed 在每次租约状态变化时关闭并重建（经典的条件广播模式），
	// 使阻塞中的 Acquire 无需 sleep 即可立即重试，同时配合 Fake 时钟的 After 处理 TTL 过期。
	changed chan struct{}
}

// NewMemoryElector 创建进程内选举器。选项非法（如重试间隔 <= 0）时返回错误。
func NewMemoryElector(opts ...ElectOption) (*MemoryElector, error) {
	e := &MemoryElector{
		clk:     clock.Real(),
		retry:   50 * time.Millisecond,
		holds:   make(map[string]*memLease),
		changed: make(chan struct{}),
	}
	for _, fn := range opts {
		if fn != nil {
			fn(e)
		}
	}
	if e.retry <= 0 {
		return nil, fmt.Errorf("cluster: retry interval must be > 0, got %s", e.retry)
	}
	return e, nil
}

// Acquire 竞选租约：空闲或被持有者的 TTL 已过期时可立即获得。
func (e *MemoryElector) Acquire(ctx context.Context, name string, ttl time.Duration) (Lease, error) {
	if name == "" || ttl <= 0 {
		return nil, errors.New("cluster: name and positive ttl are required")
	}
	for {
		e.mu.Lock()
		now := e.clk.Now()
		cur, ok := e.holds[name]
		if !ok || !now.Before(cur.expiresAt) {
			// 可获取：过期旧持有者的 token 立即失效（fencing）
			e.seq++
			l := &memLease{parent: e, name: name, gen: e.seq, ttl: ttl}
			e.holds[name] = l
			l.expiresAt = now.Add(ttl)
			e.broadcastLocked()
			e.mu.Unlock()
			return l, nil
		}
		ch := e.changed
		e.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ch: // 有人主动释放或租约被替换
		case <-e.clk.After(e.retry): // 兜底轮询，处理 TTL 过期
		}
	}
}

func (e *MemoryElector) broadcastLocked() {
	close(e.changed)
	e.changed = make(chan struct{})
}

type memLease struct {
	parent *MemoryElector
	name   string
	gen    uint64
	ttl    time.Duration

	// 以下字段只在 parent.mu 保护下访问，不引入第二把锁
	released  bool
	expiresAt time.Time
}

func (l *memLease) Renew(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e := l.parent
	e.mu.Lock()
	defer e.mu.Unlock()

	cur, ok := e.holds[l.name]
	if l.released || !ok || cur != l || !e.clk.Now().Before(l.expiresAt) {
		return ErrLeaseLost
	}
	l.expiresAt = e.clk.Now().Add(l.ttl)
	return nil
}

func (l *memLease) Release(ctx context.Context) error {
	e := l.parent
	e.mu.Lock()
	defer e.mu.Unlock()

	if cur, ok := e.holds[l.name]; ok && cur == l && !l.released {
		l.released = true
		delete(e.holds, l.name)
		e.broadcastLocked()
	} else {
		l.released = true
	}
	return nil
}
