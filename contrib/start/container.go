package start

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/deeplooplabs/orbit"
)

// 容器：把登记给 Provide 的函数解析成一张依赖图，先整体校验，再按依赖顺序逐个调用。
// 校验（形状、重复产出、缺依赖、歧义、环）全部在调用任何 provider 之前完成。

var (
	errType     = reflect.TypeFor[error]()
	cleanupType = reflect.TypeFor[func()]()
)

// builtinTypes 是 start.New 自己提供、provider 不必（也不能）再产出的类型。
var builtinTypes = map[reflect.Type]bool{
	reflect.TypeFor[context.Context](): true,
	reflect.TypeFor[*Bootstrap]():      true,
	reflect.TypeFor[*slog.Logger]():    true,
	reflect.TypeFor[*slog.LevelVar]():  true,
	reflect.TypeFor[*orbit.Health]():   true,
	reflect.TypeFor[*orbit.Emitter]():  true,
	reflect.TypeFor[Config]():          true,
}

// provider 是一个登记给 Provide 的函数，解析过形状之后的样子。
type provider struct {
	fn         reflect.Value
	name       string
	in         []reflect.Type // 固定参数的类型
	variadic   reflect.Type   // 可变参数的元素类型；不是可变参数时为 nil
	out        reflect.Type   // 产出的类型；动作函数没有产出，为 nil
	hasCleanup bool
	hasErr     bool
	invoker    bool

	args   []argSource // 与 in 一一对应
	varArg *argSource  // 可变参数的来源：图里有产出 []T 的 provider 时才非 nil
}

// argKind 是一个参数从哪里来。
type argKind int

const (
	argProvider argKind = iota // 某个 provider 的产出
	argBuiltin                 // start.New 建好的内置对象
	argConfig                  // 配置里按类型找到的一段
)

// argSource 是一个参数的来源。key 是在 Bootstrap.instances 里查它的键：产出的类型（接口参数按
// 唯一实现绑定时与 typ 不同），或参数自己的类型。
type argSource struct {
	kind argKind
	typ  reflect.Type
	key  reflect.Type
	idx  int // argProvider：产出它的 provider 下标
}

// plan 是校验通过的一张依赖图：按调用顺序排好的 provider，连同从配置里取到的段。
type plan struct {
	providers []*provider
	order     []int
	sections  map[reflect.Type]any
}

// parseProvider 校验一个 provider 的形状并拆出它的参数与产出。
//
// 接受的返回形状：P、(P, error)、(P, func())、(P, func(), error)，以及什么都不返回或只返回 error
// 的动作函数（只执行、不产出，参数照常注入）。
func parseProvider(fn any) (*provider, error) {
	v := reflect.ValueOf(fn)
	if !v.IsValid() || v.Kind() != reflect.Func {
		return nil, fmt.Errorf("start: Provide: %T is not a function", fn)
	}
	if v.IsNil() {
		return nil, errors.New("start: Provide: function is nil")
	}
	t := v.Type()
	p := &provider{fn: v, name: funcName(v)}
	for i := 0; i < t.NumIn(); i++ {
		if t.IsVariadic() && i == t.NumIn()-1 {
			p.variadic = t.In(i).Elem()
			break
		}
		p.in = append(p.in, t.In(i))
	}
	outs := make([]reflect.Type, t.NumOut())
	for i := range outs {
		outs[i] = t.Out(i)
	}
	switch {
	case len(outs) == 0:
		p.invoker = true
	case len(outs) == 1 && outs[0] == errType:
		p.invoker, p.hasErr = true, true
	case len(outs) == 1:
		p.out = outs[0]
	case len(outs) == 2 && outs[1] == errType:
		p.out, p.hasErr = outs[0], true
	case len(outs) == 2 && outs[1] == cleanupType:
		p.out, p.hasCleanup = outs[0], true
	case len(outs) == 3 && outs[1] == cleanupType && outs[2] == errType:
		p.out, p.hasCleanup, p.hasErr = outs[0], true, true
	default:
		return nil, fmt.Errorf("start: Provide: %s has signature %s; a provider returns P, (P, error), (P, func()),"+
			" (P, func(), error), nothing or error", p.name, t)
	}
	return p, nil
}

// funcName 是报错里用的 provider 名字：函数的全限定名，只留最后两段路径。
// github.com/deeplooplabs/orbit/contrib/sql/start.New 报成 sql/start.New。
func funcName(v reflect.Value) string {
	fn := runtime.FuncForPC(v.Pointer())
	if fn == nil {
		return v.Type().String()
	}
	name := fn.Name()
	if i := strings.LastIndex(name, "/"); i >= 0 {
		if j := strings.LastIndex(name[:i], "/"); j >= 0 {
			return name[j+1:]
		}
	}
	return name
}

// buildPlan 把登记的函数解析成一张校验过的依赖图。root 是 New 收到的整份配置，provider 的参数
// 没有 provider 产出时在里面按类型找一段。发现的问题全部收集起来一次报出。
func buildPlan(root reflect.Value, raw []any) (*plan, error) {
	var errs []error
	ps := make([]*provider, 0, len(raw))
	for _, fn := range raw {
		p, err := parseProvider(fn)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		ps = append(ps, p)
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	// 产出索引：一个类型只能有一个 provider。
	index := make(map[reflect.Type]int, len(ps))
	for i, p := range ps {
		if p.out == nil {
			continue
		}
		if builtinTypes[p.out] {
			errs = append(errs, fmt.Errorf("start: Provide: %s returns %s, which start.New already provides"+
				" (Bootstrap, context, logger, level var, health, emitter and start.Config come from it)", p.name, p.out))
			continue
		}
		if j, dup := index[p.out]; dup {
			errs = append(errs, fmt.Errorf("start: Provide: %s is provided by both %s and %s: register exactly one provider per type",
				p.out, ps[j].name, p.name))
			continue
		}
		index[p.out] = i
	}

	// 每个参数的来源。
	sections := make(map[reflect.Type]any)
	for _, p := range ps {
		for k, t := range p.in {
			src, err := resolveArg(root, sections, index, ps, t)
			if err != nil {
				errs = append(errs, fmt.Errorf("start: %s: parameter %d (%s): %w", p.name, k+1, t, err))
				continue
			}
			p.args = append(p.args, src)
		}
		if p.variadic != nil {
			slice := reflect.SliceOf(p.variadic)
			if j, ok := index[slice]; ok {
				p.varArg = &argSource{kind: argProvider, typ: slice, key: slice, idx: j}
			}
		}
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	order, err := topoOrder(ps)
	if err != nil {
		return nil, err
	}
	return &plan{providers: ps, order: order, sections: sections}, nil
}

// resolveArg 按顺序找一个参数 t 的来源：精确类型的 provider → 内置对象 → 接口且图里恰好一个产出
// 可赋值给它 → 配置里按类型找到的一段（只对结构体、映射、切片与指针类型；标量与接口不从配置取，
// 免得一个 string 参数悄悄拿到配置里某个同类型的字段）→ 报错。
func resolveArg(root reflect.Value, sections map[reflect.Type]any, index map[reflect.Type]int, ps []*provider, t reflect.Type) (argSource, error) {
	if j, ok := index[t]; ok {
		return argSource{kind: argProvider, typ: t, key: t, idx: j}, nil
	}
	if builtinTypes[t] {
		return argSource{kind: argBuiltin, typ: t, key: t}, nil
	}
	isInterface := t.Kind() == reflect.Interface
	if isInterface {
		var cands []int
		for j, p := range ps {
			if p.out != nil && p.out.AssignableTo(t) {
				cands = append(cands, j)
			}
		}
		switch len(cands) {
		case 1:
			j := cands[0]
			return argSource{kind: argProvider, typ: t, key: ps[j].out, idx: j}, nil
		case 0:
			// 落到"找不到"的那条报错。
		default:
			names := make([]string, len(cands))
			for i, j := range cands {
				names[i] = ps[j].name
			}
			return argSource{}, fmt.Errorf("%d providers return a type assignable to it (%s): register one that returns %s itself",
				len(cands), strings.Join(names, ", "), t)
		}
	}
	if _, ok := sections[t]; ok {
		return argSource{kind: argConfig, typ: t, key: t}, nil
	}
	if isSectionType(t) {
		section, found, err := findSection(root, t)
		if err != nil {
			return argSource{}, fmt.Errorf("config: %w", err)
		}
		if found {
			sections[t] = section.Interface()
			return argSource{kind: argConfig, typ: t, key: t}, nil
		}
	}
	const hint = "register a provider that returns it, or add a field of that type to the config passed to start.New"
	switch {
	case isInterface:
		return argSource{}, fmt.Errorf("no provider returns it or a type assignable to it: register a provider that returns it," +
			" or one that returns its only implementation")
	case !isSectionType(t):
		return argSource{}, fmt.Errorf("no provider for it: register a provider that returns it" +
			" (only struct, map, slice, array and pointer types are taken from the config)")
	}
	return argSource{}, fmt.Errorf("no provider for it and no section of that type in the config: %s", hint)
}

// isSectionType 判定一个参数类型能不能从配置里按类型取：结构体、映射、切片、数组与指针。
// 标量（string、int、time.Duration 等）不行：配置里同类型的字段到处都是，按类型取到的未必是它。
func isSectionType(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Struct, reflect.Map, reflect.Slice, reflect.Array, reflect.Pointer:
		return true
	}
	return false
}

// topoOrder 按依赖关系排出调用顺序：被依赖的先调用，彼此没有依赖关系的按登记顺序。
func topoOrder(ps []*provider) ([]int, error) {
	n := len(ps)
	dependents := make([][]int, n)
	indegree := make([]int, n)
	for i, p := range ps {
		seen := make(map[int]bool, len(p.args))
		need := func(j int) {
			if seen[j] {
				return
			}
			seen[j] = true
			dependents[j] = append(dependents[j], i)
			indegree[i]++
		}
		for _, j := range depsOf(p) {
			need(j)
		}
	}
	ready := make([]int, 0, n)
	for i := range ps {
		if indegree[i] == 0 {
			ready = append(ready, i)
		}
	}
	order := make([]int, 0, n)
	for len(ready) > 0 {
		i := ready[0]
		ready = ready[1:]
		order = append(order, i)
		for _, j := range dependents[i] {
			indegree[j]--
			if indegree[j] == 0 {
				at, _ := slices.BinarySearch(ready, j) // ready 始终有序：登记得早的先调用
				ready = slices.Insert(ready, at, j)
			}
		}
	}
	if len(order) != n {
		return nil, cycleError(ps, indegree)
	}
	return order, nil
}

// depsOf 返回 p 依赖的 provider 下标（同一个只算一次）。
func depsOf(p *provider) []int {
	var deps []int
	for _, a := range p.args {
		if a.kind == argProvider {
			deps = append(deps, a.idx)
		}
	}
	if p.varArg != nil {
		deps = append(deps, p.varArg.idx)
	}
	return deps
}

// cycleError 从还没就绪的节点里找出一个环，报出它的路径。
func cycleError(ps []*provider, indegree []int) error {
	const (
		unvisited = iota
		onPath
		done
	)
	state := make([]int, len(ps))
	var path []int
	var walk func(i int) []int
	walk = func(i int) []int {
		state[i] = onPath
		path = append(path, i)
		for _, j := range depsOf(ps[i]) {
			switch state[j] {
			case onPath:
				return append(slices.Clone(path[slices.Index(path, j):]), j)
			case unvisited:
				if c := walk(j); c != nil {
					return c
				}
			}
		}
		path = path[:len(path)-1]
		state[i] = done
		return nil
	}
	for i := range ps {
		if indegree[i] > 0 && state[i] == unvisited {
			if c := walk(i); c != nil {
				names := make([]string, len(c))
				for k, j := range c {
					names[k] = ps[j].name
				}
				return fmt.Errorf("start: dependency cycle: %s", strings.Join(names, " -> "))
			}
		}
	}
	return errors.New("start: dependency cycle")
}

// assemble 按 plan 的顺序调用全部 provider，New 返回时它们都已经跑完。
// 任何一步失败就封口并返回错误（回滚由调用方做）；全部成功则进入装配完成态。
func (b *Bootstrap) assemble(pl *plan) error {
	for _, i := range pl.order {
		p := pl.providers[i]
		b.logger.Debug("start: calling provider", "provider", p.name)
		begin := time.Now()
		if err := b.call(p); err != nil {
			return b.fail(fmt.Errorf("start: %s: %w", p.name, err))
		}
		b.logger.Debug("start: provider done", "provider", p.name, "elapsed", time.Since(begin))
		b.mu.Lock()
		b.providers = append(b.providers, p.name)
		b.mu.Unlock()
	}
	b.mu.Lock()
	b.state = stateAssembled
	b.mu.Unlock()
	return nil
}

// call 解析一个 provider 的参数并调用它。provider 返回 error 或 panic 都算失败（panic 转成带堆栈的
// 错误）；成功时把产出按类型记进 instances，把交出的 cleanup 登记进收尾表。
func (b *Bootstrap) call(p *provider) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panicked: %v\n%s", r, debug.Stack())
		}
	}()
	in := make([]reflect.Value, 0, len(p.args)+1)
	for _, a := range p.args {
		v, err := b.argValue(a)
		if err != nil {
			return err
		}
		in = append(in, v)
	}
	var out []reflect.Value
	if p.varArg != nil {
		slice, err := b.argValue(*p.varArg)
		if err != nil {
			return err
		}
		out = p.fn.CallSlice(append(in, slice))
	} else {
		out = p.fn.Call(in)
	}

	if p.invoker {
		if p.hasErr && !out[0].IsNil() {
			return out[0].Interface().(error)
		}
		return nil
	}
	product := out[0].Interface()
	next := 1
	var cleanup func()
	if p.hasCleanup {
		if !out[next].IsNil() {
			cleanup = out[next].Interface().(func())
		}
		next++
	}
	if p.hasErr && !out[next].IsNil() {
		return out[next].Interface().(error) // 出错时 cleanup 归 provider 自己管，与 Wire 的约定一致
	}
	if cleanup != nil {
		if err := b.Cleanup(cleanup); err != nil {
			cleanup() // 登记被拒（已封口）：没人替它收尾了，当场执行
			return err
		}
	}
	b.mu.Lock()
	b.instances[p.out] = product
	b.mu.Unlock()
	return nil
}

// argValue 取出一个参数的值。
func (b *Bootstrap) argValue(a argSource) (reflect.Value, error) {
	b.mu.Lock()
	inst, ok := b.instances[a.key]
	b.mu.Unlock()
	if !ok {
		return reflect.Value{}, fmt.Errorf("%s is not available", a.key) // 图已校验过，走到这里是装配层自己的 bug
	}
	v := reflect.ValueOf(inst)
	if !v.IsValid() {
		v = reflect.Zero(a.typ) // 存的是 nil 接口：给参数类型的零值
	}
	return v, nil
}

// Resolve 返回类型为 T 的产物：某个 provider 的产出、内置对象（*slog.Logger、*orbit.Health 等）或
// 配置里按类型找到的一段。New 返回之后取，装配代码用它拿要打日志、要检查的东西。
//
// 没有产出过 T 是装配代码里的笔误（provider 漏登记了），直接 panic 并说明原因。
func Resolve[T any](b *Bootstrap) T {
	v, ok := Lookup[T](b)
	if !ok {
		panic(fmt.Sprintf("start: Resolve: nothing provides %s: register a provider that returns it with start.Provide",
			reflect.TypeFor[T]()))
	}
	return v
}

// Lookup 与 Resolve 相同，但取不到时返回 false，不 panic。T 必须与 provider 声明的返回类型一致：
// provider 声明返回 http.Handler 时，按它的具体类型取不到。
func Lookup[T any](b *Bootstrap) (T, bool) {
	var zero T
	if b == nil {
		return zero, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.instances[reflect.TypeFor[T]()]
	if !ok {
		return zero, false
	}
	typed, ok := v.(T)
	return typed, ok
}

// Value 把一个值包成 provider：start.Provide(start.Value(v)) 等价于登记 func() T { return v }。
// 给某个 provider 备选项时用它，例如 start.Value([]sqlstart.Option{sqlstart.WithLogging()})。
func Value[T any](v T) func() T {
	return func() T { return v }
}
