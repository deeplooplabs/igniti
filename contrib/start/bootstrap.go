package start

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"time"

	"github.com/deeplooplabs/orbit"
	orbitlog "github.com/deeplooplabs/orbit/contrib/builtin/log"
)

// ErrSealed 表示 Bootstrap 已经封口、不能再装配：启用 starter 失败、被 Abort，或 Run 已经开始。
// 因启用失败而封口时，错误链里同时带着导致失败的那个错误。
var ErrSealed = errors.New("start: bootstrap is sealed")

// state 是 Bootstrap 的生命周期：装配 → 运行 → 已收尾；装配阶段有两个提前出口。
type state int

const (
	stateBuilding state = iota // New 之后、Run 之前：可以启用 starter 与登记
	stateRunning               // Run 之内：内核接管，登记与回滚都拒绝
	stateFinished              // Run 已返回，收尾已做完
	stateAborted               // Run 之前被 Abort，已回滚
	stateFailed                // 启用 starter 失败：已封口，等 Abort 或 Run 来回滚
)

// Bootstrap 是一次服务生命周期的装配点：New 按声明启用 starter，登记方法挂上业务组件，最后 Run。
// 它同时是 starter 在 Build 里拿到的 Builder。
//
// 生命周期：装配（New 之后）→ 运行（Run 之内）→ 已收尾（Run 返回）。装配阶段有两个提前出口：
// 启用 starter 失败与 Abort。离开装配态之后，登记方法都返回包裹 ErrSealed 的错误。
//
// Bootstrap 不是 DI 容器：它记下的只有 starter 的产物（按 starter 的名字，经 Starter.Get 取）、
// unit、closer、drain 与健康检查，不按类型存取对象；业务组件之间的依赖用普通构造函数参数传递。
type Bootstrap struct {
	ctx      context.Context
	cfg      Config
	cfgRoot  reflect.Value // New 收到的整份配置：之后 Enable 的 starter 还要在里面找配置段
	levelVar *slog.LevelVar
	logger   *slog.Logger
	flush    orbitlog.Flushable
	health   *orbit.Health
	emitter  *orbit.Emitter

	mu        sync.Mutex
	state     state
	failed    error // stateFailed 时的原因
	inUse     bool  // 有一个 starter 正在启用（Build 在跑）
	ran       bool  // Run 已经做完收尾返回
	units     []orbit.Unit
	unitNames map[string]struct{}
	drains    []func(context.Context) error
	table     []*trackedCloser // 收尾表：Closer 与 Cleanup 登记的，按登记顺序、逆序执行
	products  map[string]any   // 已启用 starter 的产物，键是 starter 的名字
	starters  []string         // starter 的启用顺序

	abortOnce sync.Once
	abortErr  error
}

// Config 返回 New 从应用配置里取到的 start.Config 段。
func (b *Bootstrap) Config() Config { return b.cfg }

// Logger 返回装配层的日志器。Run 返回之后它仍可用，最后一次刷出由 New 返回的 cleanup 负责。
func (b *Bootstrap) Logger() *slog.Logger { return b.logger }

// LevelVar 实现 Builder。
func (b *Bootstrap) LevelVar() *slog.LevelVar { return b.levelVar }

// Health 返回健康注册表：状态由 Run 推进，检查项用 Check 登记。
func (b *Bootstrap) Health() *orbit.Health { return b.health }

// Emitter 返回本次运行的事件作用域，生命周期事件在 Run 期间经它投递。
func (b *Bootstrap) Emitter() *orbit.Emitter { return b.emitter }

// enableDeclared 启用 start.With 声明的 starter（按声明顺序），是 New 的最后一步。
//
// 声明先整体校验一遍：同一个 starter 声明两次、某个配置段找不到或有歧义，都在构造任何东西之前报错。
// 任一个启用失败就封口并返回错误；回滚由调用方做。
func (b *Bootstrap) enableDeclared(declared []Declaration) error {
	seen := make(map[string]struct{}, len(declared))
	for _, d := range declared {
		name := d.Name()
		if _, dup := seen[name]; dup {
			return b.fail(fmt.Errorf("start: starter %q is declared twice", name))
		}
		seen[name] = struct{}{}
		if _, err := b.section(name, d.sectionType()); err != nil {
			return b.fail(err)
		}
	}
	for _, d := range declared {
		if _, err := d.enable(b); err != nil {
			return err // enable 已经封口
		}
	}
	return nil
}

// section 在 New 收到的配置里按类型找到名为 name 的 starter 的配置段（规则见 findSection）。
// 出错时返回 start: <名字>: … 形式的错误，说明缺什么、该怎么加。
func (b *Bootstrap) section(name string, t reflect.Type) (reflect.Value, error) {
	section, found, err := findSection(b.cfgRoot, t)
	switch {
	case err != nil:
		return reflect.Value{}, fmt.Errorf("start: %s: config: %w", name, err)
	case !found:
		return reflect.Value{}, fmt.Errorf("start: %s: config has no section of type %s: add a field of that type to the config passed to start.New", name, t)
	}
	return section, nil
}

// enable 构造并启用一个 starter，是 Starter.Enable 的非泛型主体：声明在 start.With 里的与之后经
// Enable / Provide 启用的走同一条路。
//
//   - 已启用且这次没带定制：幂等，返回已有产物。
//   - 已启用又带了定制：冲突，报错。定制只在第一次启用时生效，静默丢掉会让应用带着错的配置跑。
//   - 失败（配置段找不到、构造或 Build 出错或 panic）：返回 start: <名字>: … 形式的错误并封口，
//     后面的 starter 不再启用。不回滚——回滚只有 Abort 一个入口（New 返回的 cleanup 就是它），
//     这样业务自己的 cleanup 能登记在 starter 的资源之后、抢在它们之前执行。
func (b *Bootstrap) enable(name string, customized bool, sectionType reflect.Type, construct func(section reflect.Value) (any, error)) (any, error) {
	b.mu.Lock()
	if b.state != stateBuilding {
		err := b.sealedLocked()
		b.mu.Unlock()
		return nil, err
	}
	if p, ok := b.products[name]; ok {
		b.mu.Unlock()
		if customized {
			return nil, b.fail(fmt.Errorf("start: %s: already enabled; pass its options where it is first enabled", name))
		}
		return p, nil
	}
	if b.inUse {
		b.mu.Unlock()
		return nil, errors.New("start: Enable is already running on this bootstrap")
	}
	b.inUse = true
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.inUse = false
		b.mu.Unlock()
	}()

	section, err := b.section(name, sectionType)
	if err != nil {
		return nil, b.fail(err)
	}
	b.logger.Debug("start: building starter", "starter", name)
	begin := time.Now()
	p, err := construct(section)
	if err != nil {
		return nil, b.fail(fmt.Errorf("start: %s: %w", name, err))
	}
	b.logger.Debug("start: starter built", "starter", name, "elapsed", time.Since(begin))
	b.mu.Lock()
	b.products[name] = p
	b.starters = append(b.starters, name)
	b.mu.Unlock()
	return p, nil
}

// product 返回名为 name 的 starter 的产物。
func (b *Bootstrap) product(name string) (any, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.products[name]
	return p, ok
}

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

// Cleanup 实现 Builder：登记函数形态的收尾（Wire 的 cleanup），与 Closer 登记的资源同表、按登记逆序。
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

// Attach 登记一个业务组件的收尾。两个入参是 Wire 形状构造函数（func New(...) (T, func(), error)）的后两个
// 返回值：err 非 nil 时原样返回它，不碰 cleanup；否则把 cleanup 登记进 Bootstrap 的收尾表。
//
// 手工装配里业务组件因此只有一句（组件的值照常从构造函数接）：
//
//	store, closeStore, err := kv.New(sqlstarter.Starter.Get(boot), boot.Logger())
//	if err := boot.Attach(closeStore, err); err != nil {
//	    return err
//	}
//
// cleanup 登记在 start.With 声明的 starter 之后，按逆序先于它们收尾——业务组件先于它用到的连接池关闭。
// nil cleanup 被跳过。Bootstrap 已封口时返回错误，并在这里把 cleanup 做掉：它不会有人收尾了，别漏。
func (b *Bootstrap) Attach(cleanup func(), err error) error {
	if err != nil {
		return err
	}
	if b == nil {
		if cleanup != nil {
			cleanup()
		}
		return errors.New("start: Attach: bootstrap is nil")
	}
	if cerr := b.Cleanup(cleanup); cerr != nil {
		if cleanup != nil {
			cleanup()
		}
		return cerr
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
		return fmt.Errorf("%w after a failed Enable: %w", ErrSealed, b.failed)
	case stateAborted:
		return fmt.Errorf("%w: aborted", ErrSealed)
	default:
		return fmt.Errorf("%w: Run has been called", ErrSealed)
	}
}
