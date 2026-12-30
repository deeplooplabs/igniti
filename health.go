package igniti

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// State 是应用健康状态机：Starting → Running → Draining（单调递增，不可回退）。
type State int32

const (
	// StateStarting 是 NewHealth 之后、Run 开始之前的状态。
	StateStarting State = iota
	// StateRunning 表示 Run 已开始。
	StateRunning
	// StateDraining 表示摘流已开始（或进程正在退出）；此后永不回退。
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
// 核心只管状态与检查，零策略：超时由调用方 ctx 决定，HTTP 呈现层在 contrib/builtin/health。
// 不做接口断言自动收集 —— 要注册就显式 Register。
type Health struct {
	mu     sync.RWMutex
	checks []healthCheck

	state atomic.Int32
}

// NewHealth 创建一个处于 StateStarting 的注册表。
func NewHealth() *Health { return &Health{} }

// Register 显式注册一个检查项。
// name 为空、check 为 nil、或 name 与已有检查项重复时返回错误（不静默忽略、不重复注册）。
func (h *Health) Register(name string, check func(ctx context.Context) error) error {
	if name == "" {
		return errors.New("igniti: health check name is empty")
	}
	if check == nil {
		return fmt.Errorf("igniti: health check %q is nil", name)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range h.checks {
		if c.name == name {
			return fmt.Errorf("igniti: duplicate health check %q", name)
		}
	}
	h.checks = append(h.checks, healthCheck{name: name, fn: check})
	return nil
}

// State 返回当前状态（单调递增，绝不回退）。
func (h *Health) State() State { return State(h.state.Load()) }

// Check 并发执行全部检查项，返回按注册顺序聚合的 errors.Join（每项错误带名字前缀）。
//
// 遵守调用方 ctx：任一检查项未在 ctx 取消/超时前返回时，Check 不等它完成，
// 立即把未完成项记为对应 ctx 错误并返回（不因卡死的检查项永久阻塞）。
func (h *Health) Check(ctx context.Context) error {
	checks, errs := h.runChecks(ctx)
	var joined []error
	for i, err := range errs {
		if err != nil {
			joined = append(joined, fmt.Errorf("%s: %w", checks[i].name, err))
		}
	}
	return errors.Join(joined...)
}

// Report 并发执行全部检查项，返回每个检查名对应的结果（通过的项值为 nil）。
//
// 与 Check 相同的 ctx 契约：超时/取消时未完成项的值为 ctx 错误。返回的 map 非 nil。
func (h *Health) Report(ctx context.Context) map[string]error {
	checks, errs := h.runChecks(ctx)
	out := make(map[string]error, len(checks))
	for i, c := range checks {
		out[c.name] = errs[i]
	}
	return out
}

type checkOutcome struct {
	idx int
	err error
}

func (h *Health) runChecks(ctx context.Context) ([]healthCheck, []error) {
	h.mu.RLock()
	checks := make([]healthCheck, len(h.checks))
	copy(checks, h.checks)
	h.mu.RUnlock()

	errs := make([]error, len(checks))
	if len(checks) == 0 {
		return checks, errs
	}
	if ctx == nil {
		for i, c := range checks {
			errs[i] = fmt.Errorf("%s: %w", c.name, errors.New("nil context"))
		}
		return checks, errs
	}

	// 带缓冲 channel：即使 Check/Report 因 ctx 超时提前返回，迟到的结果也能写入而不卡住发送 goroutine。
	outCh := make(chan checkOutcome, len(checks))
	for i, c := range checks {
		go func(i int, c healthCheck) {
			outCh <- checkOutcome{idx: i, err: runCheck(ctx, c)}
		}(i, c)
	}

	done := make([]bool, len(checks))
	received := 0
collect:
	for received < len(checks) {
		select {
		case r := <-outCh:
			errs[r.idx] = r.err
			done[r.idx] = true
			received++
		case <-ctx.Done():
			// 先把已经到达的结果收干净（避免 select 随机性丢掉刚好完成的检查），再标记剩余项超时。
			for {
				select {
				case r := <-outCh:
					errs[r.idx] = r.err
					done[r.idx] = true
					received++
				default:
					break collect
				}
			}
		}
	}
	for i, c := range checks {
		if !done[i] {
			errs[i] = fmt.Errorf("%s: %w", c.name, ctx.Err())
		}
	}
	return checks, errs
}

func runCheck(ctx context.Context, c healthCheck) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("check panicked: %v\n%s", r, debug.Stack())
		}
	}()
	return c.fn(ctx)
}

func (h *Health) advance(to State) {
	for {
		cur := h.state.Load()
		if State(cur) >= to {
			return
		}
		if h.state.CompareAndSwap(cur, int32(to)) {
			return
		}
	}
}

func (h *Health) setRunning()  { h.advance(StateRunning) }
func (h *Health) setDraining() { h.advance(StateDraining) }
