// Package clock 提供时间接缝：生产用 Real，测试注入 Fake 以确定性断言
// TTL / 过期 / stale 边界，而不是 sleep 真实时间。
//
// 消费方是 contrib/cluster（租约续约）、contrib/registry（缓存 stale 判定）、
// contrib/schedule。Fake 必须公开 —— 放在 internal 里外部用户就拿不到。
package clock

import (
	"sync"
	"time"
)

// Clock 是时间源接缝，语义与标准库一致。
type Clock interface {
	// Now 返回当前时间。
	Now() time.Time
	// After 在 d 之后向返回的 channel 发送当前时间（语义同 time.After）。
	After(d time.Duration) <-chan time.Time
}

type realClock struct{}

// Real 返回基于标准库的真实时钟。
func Real() Clock { return realClock{} }

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

type waiter struct {
	deadline time.Time
	ch       chan time.Time
}

// Fake 是可控时钟：时间只在 Advance / Set 时前进。
type Fake struct {
	mu      sync.Mutex
	now     time.Time
	waiters []*waiter
}

// NewFake 返回一个从 t 开始的假时钟。
func NewFake(t time.Time) *Fake { return &Fake{now: t} }

// Now 返回当前假时间。
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// After 返回一个在假时间推进到 deadline 之后被唤醒的 channel。
// d <= 0 时立即就绪。
func (f *Fake) After(d time.Duration) <-chan time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()

	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- f.now
		return ch
	}
	f.waiters = append(f.waiters, &waiter{deadline: f.now.Add(d), ch: ch})
	return ch
}

// Advance 把假时间向前推进 d，并唤醒所有已到期的 After。
func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
	f.fire()
}

// Set 把假时间设为 t（可以后退），并唤醒所有已到期的 After。
func (f *Fake) Set(t time.Time) {
	f.mu.Lock()
	f.now = t
	f.mu.Unlock()
	f.fire()
}

func (f *Fake) fire() {
	f.mu.Lock()
	now := f.now
	var due []*waiter
	kept := f.waiters[:0]
	for _, w := range f.waiters {
		if !w.deadline.After(now) {
			due = append(due, w)
			continue
		}
		kept = append(kept, w)
	}
	f.waiters = kept
	f.mu.Unlock()

	for _, w := range due {
		w.ch <- now
	}
}

// 编译期保证 Fake 满足 Clock。
var _ Clock = (*Fake)(nil)
