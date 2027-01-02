package start

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"

	"github.com/deeplooplabs/orbit"
	orbitlog "github.com/deeplooplabs/orbit/contrib/builtin/log"
)

// ErrSealed 表示 Bootstrap 已经封口、不能再登记：New 已经返回（装配完成）、某个 provider 失败、
// 被 Abort，或 Run 已经开始。因 provider 失败而封口时，错误链里同时带着导致失败的那个错误。
var ErrSealed = errors.New("start: bootstrap is sealed")

// state 是 Bootstrap 的生命周期：装配 → 已装配 → 运行 → 已收尾；装配阶段有两个提前出口。
type state int

const (
	stateBuilding  state = iota // New 之内：provider 正在被调用，可以登记
	stateAssembled              // New 已返回：装配完成，登记封口，等 Run 或 Abort
	stateRunning                // Run 之内：内核接管，登记与回滚都拒绝
	stateFinished               // Run 已返回，收尾已做完
	stateAborted                // Run 之前被 Abort，已回滚
	stateFailed                 // 某个 provider 失败：已封口，等回滚
)

// Bootstrap 是一次服务生命周期的装配点：New 按依赖顺序调用登记的 provider，它们在调用期间把 unit、
// closer、摘流动作与健康检查登记进来，最后 Run。它同时是 starter 在 Build 里拿到的 Builder，
// 也是 provider 可以直接要的依赖（*start.Bootstrap）。
//
// 生命周期：装配（New 之内）→ 已装配（New 返回）→ 运行（Run 之内）→ 已收尾（Run 返回）。
// 登记只在装配期间有效：New 返回之后 Unit / Closer / Cleanup / Drain / Check 都返回包裹 ErrSealed
// 的错误——要登记的东西交给一个 provider 去登记。
//
// 它按类型存取 provider 产出的东西（Resolve / Lookup），但不是通用的 DI 容器：图在 New 里一次
// 校验、一次调用完，不支持运行期再登记 provider，也不按名字解析。
type Bootstrap struct {
	ctx      context.Context
	cfg      Config
	levelVar *slog.LevelVar
	logger   *slog.Logger
	flush    orbitlog.Flushable
	health   *orbit.Health
	emitter  *orbit.Emitter

	mu        sync.Mutex
	state     state
	failed    error // stateFailed 时的原因
	ran       bool  // Run 已经做完收尾返回
	units     []orbit.Unit
	unitNames map[string]struct{}
	drains    []func(context.Context) error
	table     []*trackedCloser     // 收尾表：Closer 与 Cleanup 登记的，按登记顺序、逆序执行
	instances map[reflect.Type]any // provider 的产出、内置对象与配置段，按类型存
	providers []string             // 已调用完的 provider，按调用顺序

	abortOnce sync.Once
	abortErr  error
}

// Config 返回 New 从应用配置里取到的 start.Config 段。
func (b *Bootstrap) Config() Config { return b.cfg }

// Context 返回贯穿整个生命周期的 ctx：New 收到的那个。starter 的 Build 收到的是同一个，
// provider 把它声明成参数也会拿到它。
func (b *Bootstrap) Context() context.Context { return b.ctx }

// Logger 返回装配层的日志器。Run 返回之后它仍可用，最后一次刷出由 New 返回的 cleanup 负责。
func (b *Bootstrap) Logger() *slog.Logger { return b.logger }

// LevelVar 实现 Builder。
func (b *Bootstrap) LevelVar() *slog.LevelVar { return b.levelVar }

// Health 返回健康注册表：状态由 Run 推进，检查项用 Check 登记。
func (b *Bootstrap) Health() *orbit.Health { return b.health }

// Emitter 返回本次运行的事件作用域，生命周期事件在 Run 期间经它投递。
func (b *Bootstrap) Emitter() *orbit.Emitter { return b.emitter }

// fail 记下原因并封口；不回滚。
func (b *Bootstrap) fail(cause error) error {
	b.mu.Lock()
	b.state = stateFailed
	b.failed = cause
	b.mu.Unlock()
	return cause
}

// Unit 实现 Builder：登记一个运行单元。
func (b *Bootstrap) Unit(name string, u orbit.Unit) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.openLocked(); err != nil {
		return err
	}
	if name == "" {
		return errors.New("start: unit name is empty")
	}
	if u == nil {
		return fmt.Errorf("start: unit %q is nil", name)
	}
	if _, dup := b.unitNames[name]; dup {
		return fmt.Errorf("start: duplicate unit name %q", name)
	}
	b.unitNames[name] = struct{}{}
	b.units = append(b.units, orbit.Named(name, u))
	return nil
}

// Closer 实现 Builder：登记必须在 unit 之后关闭的资源（见 Builder 的方法说明）。
func (b *Bootstrap) Closer(cs ...orbit.Closer) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.openLocked(); err != nil {
		return err
	}
	for _, c := range cs {
		if c != nil {
			b.table = append(b.table, &trackedCloser{Closer: c})
		}
	}
	return nil
}

// Cleanup 实现 Builder：登记函数形态的收尾（provider 交出的 func()），与 Closer 登记的资源同表、
// 按登记逆序。
func (b *Bootstrap) Cleanup(fns ...func()) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.openLocked(); err != nil {
		return err
	}
	for _, fn := range fns {
		if fn != nil {
			b.table = append(b.table, &trackedCloser{Closer: cleanupCloser(fn)})
		}
	}
	return nil
}

// Drain 实现 Builder：登记摘流动作。
func (b *Bootstrap) Drain(fns ...func(context.Context) error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.openLocked(); err != nil {
		return err
	}
	for _, fn := range fns {
		if fn != nil {
			b.drains = append(b.drains, fn)
		}
	}
	return nil
}

// Check 实现 Builder：登记健康检查。
func (b *Bootstrap) Check(name string, fn func(context.Context) error) error {
	b.mu.Lock()
	err := b.openLocked()
	b.mu.Unlock()
	if err != nil {
		return err
	}
	return b.health.Register(name, fn)
}

// openLocked 要求 Bootstrap 处于装配态（调用方持有 b.mu）。
func (b *Bootstrap) openLocked() error {
	if b.state != stateBuilding {
		return b.sealedLocked()
	}
	return nil
}

// sealedLocked 按封口原因生成错误（调用方持有 b.mu）。
func (b *Bootstrap) sealedLocked() error {
	switch b.state {
	case stateFailed:
		return fmt.Errorf("%w after a failed provider: %w", ErrSealed, b.failed)
	case stateAborted:
		return fmt.Errorf("%w: aborted", ErrSealed)
	case stateAssembled:
		return fmt.Errorf("%w: assembly is complete (start.New has returned): register from a provider", ErrSealed)
	default:
		return fmt.Errorf("%w: Run has been called", ErrSealed)
	}
}
