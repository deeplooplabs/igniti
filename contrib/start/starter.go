package start

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"slices"
)

// Declaration 是 start.With 接受的东西：一个 *Starter[C, P]。它只能由 NewStarter 产出，应用不必写
// 这个类型名——把各 starter 包导出的 Starter 变量传给 start.With 即可。
type Declaration interface {
	// Name 是 starter 的名字，用于日志与错误归属；在一个 Bootstrap 里唯一。
	Name() string
	// sectionType 是这个 starter 的配置段类型。
	sectionType() reflect.Type
	// enable 在 b 上构造并启用这个 starter，返回它的产物。
	enable(b *Bootstrap) (any, error)
}

// Starter 是一个 starter 的声明，也是应用取它的产物的句柄：C 是配置段的类型，P 是产物的类型（用指针）。
//
// 各 starter 包导出一个包级变量，应用把它传给 start.With，需要定制时先用 With 带上选项：
//
//	start.With(webstarter.Starter, sqlstarter.Starter.With(sqlstarter.WithLogging()))
//
// 声明之后由装配层构造：在配置里按类型找到 C 的那一段，调 new 得到产物，带上的定制作用在产物上，
// 最后调 build。应用要产物时用 Get：
//
//	dbs := sqlstarter.Starter.Get(boot)
//
// With 返回的是副本，包级的 Starter 变量不被修改，同一个声明可以在多个 Bootstrap 里复用。
type Starter[C, P any] struct {
	name   string
	new    func(cfg C) P
	build  func(p P, ctx context.Context, b Builder) error
	custom []func(P)
}

// NewStarter 定义一个 starter，官方与第三方同一个入口：
//
//		var Starter = start.NewStarter("redis", newClient, (*Client).Build)
//
//	  - name 非空，用于日志与错误归属；在一个 Bootstrap 里唯一。
//	  - C 是配置段的类型。应用的配置结构体里有且仅有一个这个类型的字段（值，或非 nil 的指针），那就是
//	    它的配置段——装配层按类型找，应用不必指出它在哪。
//	  - new 只存配置、不做 I/O，返回产物（指针类型）。
//	  - build 做校验、建资源，并把 unit、closer、健康检查登记进 Builder。它就是产物 Build 方法的形状
//	    （接收者在前的那个），所以直接写 (*Client).Build；产物是没法加方法的第三方类型时传一个
//	    同形的函数。它在 New 或 Enable 的调用栈里同步执行，收到 New 的 ctx；返回 error 或 panic 都算
//	    启用失败。建好的资源当场用 Builder.Closer 登记，之后的步骤再失败也不需要自己回滚。
//
// starter 之间不互相依赖：要 *orbit.Health、*slog.Logger 这些共用的东西，在 build 里向 Builder 要。
//
// name 为空、new 或 build 为 nil、C 是接口类型，直接 panic：这是装配代码里的笔误，按 contrib/web 的
// MountHealth 的先例在装配期尽快暴露。
func NewStarter[C, P any](name string, new func(cfg C) P, build func(p P, ctx context.Context, b Builder) error) *Starter[C, P] {
	switch {
	case name == "":
		panic("start: NewStarter: name is empty")
	case new == nil:
		panic("start: NewStarter: new is nil")
	case build == nil:
		panic("start: NewStarter: build is nil")
	case reflect.TypeFor[C]().Kind() == reflect.Interface:
		panic("start: NewStarter: config type must not be an interface")
	}
	return &Starter[C, P]{name: name, new: new, build: build}
}

// Name 返回 starter 的名字。
func (s *Starter[C, P]) Name() string { return s.name }

// With 返回一个追加了定制的副本：定制在 build 之前、按书写顺序作用在产物上；nil 被跳过。
// 选项就是各 starter 包自己的 Option（形如 func(*产物)），例如 webstarter.WithHandler。
//
// 定制只在 starter 第一次启用时生效：同一个 starter 先不带定制启用过、再带定制启用，Enable 报错。
func (s *Starter[C, P]) With(opts ...func(P)) *Starter[C, P] {
	return &Starter[C, P]{name: s.name, new: s.new, build: s.build, custom: append(slices.Clone(s.custom), opts...)}
}

// WithOptions 与 Starter.With 相同，只是收一个 Option 切片：选项是按条件拼出来的、或要从一个
// opts ...Option 参数原样转发时用。单个选项直接写进 Starter.With 即可（什么都不带时传 Starter 本身）。
//
//	var opts []sqlstarter.Option
//	if cfg.TraceSQL {
//	    opts = append(opts, sqlstarter.WithLogging(orbitsql.WithArgs()))
//	}
//	start.With(start.WithOptions(sqlstarter.Starter, opts...))
//
// Go 不允许方法带类型参数，Starter.With 只能收 func(P) 形状的散选项，具名的 Option 切片摊不进去；
// 这个函数替你转。
func WithOptions[C, P any, O ~func(P)](s *Starter[C, P], opts ...O) *Starter[C, P] {
	fns := make([]func(P), len(opts))
	for i, opt := range opts {
		fns[i] = opt
	}
	return s.With(fns...)
}

// Enable 在 b 上构造并启用这个 starter，返回它的产物；配置段由装配层在 New 收到的配置里按类型找。
//
// 一般装配用 start.With 声明即可，不必调它。两个用得上的地方：
//   - Google Wire：各 starter 包的 Provide 内部就是它，provider 需要业务产物时（如 web 的根 handler）
//     把业务产物接进来再 Enable；
//   - 手工装配里要先拿到 Bootstrap 才能给出定制的（例如钩子要用 Bootstrap 的日志器）。
//
// 幂等：已经启用过、且这次没带定制时，直接返回已有的产物——同一个 starter 既可以声明在 start.With 里，
// 也可以被 Provide 投影成产物。
//
// 失败（配置段找不到、build 返回 error 或 panic）时返回 start: <名字>: … 形式的错误并封口，后面的
// 启用与登记都被拒绝；已建好的资源由 Abort（New 返回的 cleanup 就是它）逆序回滚。
func (s *Starter[C, P]) Enable(b *Bootstrap) (P, error) {
	var zero P
	if b == nil {
		return zero, errors.New("start: Enable: bootstrap is nil")
	}
	opts := slices.DeleteFunc(slices.Clone(s.custom), func(opt func(P)) bool { return opt == nil })
	p, err := b.enable(s.name, len(opts) > 0, reflect.TypeFor[C](), func(section reflect.Value) (any, error) {
		return s.construct(b.ctx, b, section.Interface().(C), opts)
	})
	if err != nil {
		return zero, err
	}
	typed, ok := p.(P)
	if !ok {
		panic(fmt.Sprintf("start: starter %q is enabled with a different product type %T", s.name, p))
	}
	return typed, nil
}

// Get 返回这个 starter 的产物，Build 已经做完，可以立即使用。
//
// 只对启用过的 starter 有效。没启用就取是装配代码里的笔误（声明漏了），直接 panic 并说明原因，
// 与 NewStarter 的入参校验同一类：它只会发生在 Run 之前，越早暴露越好。
func (s *Starter[C, P]) Get(b *Bootstrap) P {
	if b == nil {
		panic("start: Get: bootstrap is nil")
	}
	p, ok := b.product(s.name)
	if !ok {
		panic(fmt.Sprintf("start: starter %q is not enabled: declare it in start.With or call Enable first", s.name))
	}
	typed, ok := p.(P)
	if !ok {
		panic(fmt.Sprintf("start: starter %q is enabled with a different product type %T", s.name, p))
	}
	return typed
}

// sectionType 实现 Declaration。
func (s *Starter[C, P]) sectionType() reflect.Type { return reflect.TypeFor[C]() }

// enable 实现 Declaration。
func (s *Starter[C, P]) enable(b *Bootstrap) (any, error) {
	p, err := s.Enable(b)
	if err != nil {
		return nil, err // 别把类型化了的 nil 指针装进 any 返回
	}
	return p, nil
}

// construct 是 new → 定制 → build 三步；任何一步 panic 都转成带堆栈的错误（§15.4：不让它打崩调用方）。
func (s *Starter[C, P]) construct(ctx context.Context, b *Bootstrap, cfg C, opts []func(P)) (p any, err error) {
	step := "new"
	defer func() {
		if r := recover(); r != nil {
			p, err = nil, fmt.Errorf("%s panicked: %v\n%s", step, r, debug.Stack())
		}
	}()
	product := s.new(cfg)
	if isNilValue(product) {
		return nil, errors.New("new returned a nil product")
	}
	step = "customize"
	for _, opt := range opts {
		opt(product)
	}
	step = "Build"
	if err := s.build(product, ctx, b); err != nil {
		return nil, err
	}
	return product, nil
}

// isNilValue 判定接口值本身为 nil，或装着 nil 的指针 / 函数 / map / 切片 / channel。
func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	switch rv := reflect.ValueOf(v); rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	}
	return false
}
