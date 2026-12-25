package ignite

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// State 是应用健康状态机：Starting → Running → Draining（单向，不可回退）。
type State int32

const (
	// StateStarting 是 NewHealth 之后、Run 开始之前的状态。
	StateStarting State = iota
	// StateRunning 表示 Run 已开始。
	StateRunning
	// StateDraining 表示摘流已开始；此后永不回退。
	StateDraining
)

func (s State) String() string {
	switch s {
	case StateStarting:
		return "starting"
	case StateRunning:
		return "running"
	case StateDraining:
		return "draining"
	default:
		return fmt.Sprintf("unknown(%d)", int32(s))
	}
}

type healthCheck struct {
	name string
	fn   func(ctx context.Context) error
}

// Health 是健康状态与检查注册表。
//
// 核心只管状态与检查，零策略：超时由调用方 ctx 决定，HTTP 呈现层在 contrib/health。
// 不做接口断言自动收集 —— 要注册就显式 Add。
type Health struct {
	mu     sync.RWMutex
	checks []healthCheck

	state atomic.Int32
}

// NewHealth 创建一个处于 StateStarting 的注册表。
func NewHealth() *Health { return &Health{} }

// Add 显式注册一个检查项。check 为 nil 时忽略。
func (h *Health) Add(name string, check func(ctx context.Context) error) {
	if check == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.checks = append(h.checks, healthCheck{name: name, fn: check})
}

// State 返回当前状态。
func (h *Health) State() State { return State(h.state.Load()) }

// Check 并发执行全部检查项，返回 errors.Join（每项错误带名字前缀）。
// 超时与取消完全由调用方的 ctx 决定；单个检查 panic 会被转成错误，不影响其他检查。
func (h *Health) Check(ctx context.Context) error {
	h.mu.RLock()
	checks := make([]healthCheck, len(h.checks))
	copy(checks, h.checks)
	h.mu.RUnlock()

	if len(checks) == 0 {
		return nil
	}

	errs := make([]error, len(checks))
	var wg sync.WaitGroup
	for i, c := range checks {
		wg.Add(1)
		go func(i int, c healthCheck) {
			defer wg.Done()
			errs[i] = runCheck(ctx, c)
		}(i, c)
	}
	wg.Wait()

	var joined []error
	for _, err := range errs {
		if err != nil {
			joined = append(joined, err)
		}
	}
	return errors.Join(joined...)
}

func runCheck(ctx context.Context, c healthCheck) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%s: check panicked: %v", c.name, r)
		}
	}()
	if e := c.fn(ctx); e != nil {
		return fmt.Errorf("%s: %w", c.name, e)
	}
	return nil
}

func (h *Health) setRunning()  { h.state.Store(int32(StateRunning)) }
func (h *Health) setDraining() { h.state.Store(int32(StateDraining)) }
