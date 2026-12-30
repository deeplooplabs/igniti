// Package zerolog 把 zerolog 接进 igniti 的日志接线：JSON / Console 的签名匹配
// ignitilog.NewHandler 的 build 参数，与 StdlibJSON / StdlibText 可互换。
//
//	h, flush, err := ignitilog.NewHandler(zerolog.JSON, ignitilog.Config{
//		Level:  "info",
//		Writer: os.Stderr,
//	})
//	logger := slog.New(ignitilog.NewAttrsHandler(h))
//	// 关停时刷出（或交给框架：igniti.WithClosers(ignitilog.Closer{F: flush})）
//
// 包名就是 zerolog，与 github.com/rs/zerolog 同名：同一文件同时 import 两者时，请给本包起别名
// （如 ignitizerolog "github.com/deeplooplabs/igniti/contrib/log/zerolog"），包内用 rszerolog 引用上游。
//
// 做什么：
//   - 记录经 zerolog.NewSlogHandler（zerolog 官方的 slog.Handler，v1.35 起）写出。
//   - 级别由 Config.LevelVar 驱动：contrib/builtin/debug 的 /loglevel 运行时改级别即时生效。
//     低于 Debug 的 slog 级别记为 zerolog 的 trace；Error 及以上一律记为 error——
//     永不映射到 fatal / panic（slog 没有 os.Exit 与 panic 语义）。
//   - AddSource 用 zerolog 自己的 CallerMarshalFunc 渲染 slog 记录的调用点（caller 字段）。
//   - 组语义遵守 slog 契约：WithGroup 之前 WithAttrs 的属性留在外层，之后的属性与记录自带
//     的属性落在组内（上游 SlogHandler v1.35.1 会把前者也塞进组里，由本包自己持有组状态绕开）。
//   - Flushable 由 ignitilog.NewHandler 按 Writer 能力派生（bufio Flush / 普通文件 fsync），
//     本包不另造一份。
//
// 输出格式跟 zerolog 的惯例，由它的包级变量决定（本包不读也不写），与 StdlibJSON 的差异都是
// zerolog 自己的约定，换后端前请核对：
//   - 字段名 time / level（小写）/ message 来自 TimestampFieldName / LevelFieldName / MessageFieldName，
//     时间按 TimeFieldFormat 格式化（默认 RFC3339，秒级）；
//   - duration 按 DurationFieldUnit / DurationFieldInteger 编码（默认毫秒整数，不是纳秒）；
//   - 组不嵌套：WithGroup / slog.Group 展平成点号键（"http.method"）；
//   - []byte 编码为 JSON 字符串，不是 base64。
//
// 另外 zerolog.SetGlobalLevel 设的全局级别照常生效（zerolog 的事件构造绕不开它）。
//
// 不做什么：不调 slog.SetDefault，不读环境变量 / os.Args / 配置文件，不 import 核心 igniti。
package zerolog

import (
	"context"
	"io"
	"log/slog"
	"runtime"
	"sync"
	"time"

	rszerolog "github.com/rs/zerolog"

	ignitilog "github.com/deeplooplabs/igniti/contrib/builtin/log"
)

// JSON 按 Config 构造 zerolog 默认 JSON 输出的 slog.Handler，签名匹配 ignitilog.NewHandler 的
// build 参数，可直接传入 NewHandler，也可独立调用（归一化规则同 StdlibJSON，Level 非法时返回 error）。
func JSON(cfg ignitilog.Config) (slog.Handler, error) {
	return via(jsonBuild, cfg)
}

// Console 按 Config 构造 zerolog.ConsoleWriter 人类可读格式的 slog.Handler，签名匹配
// ignitilog.NewHandler 的 build 参数，可直接传入 NewHandler，也可独立调用。
// 形如 `2026-12-27T20:12:48+08:00 INF handler.go:42 > message key=value`：
// 时间按 RFC3339 输出（zerolog 控制台默认的 time.Kitchen 没有日期），不带 ANSI 颜色
// （zerolog 默认无论是否终端都着色；日志常被管道和采集器接走，与 zap.Console / StdlibText 一致）。
func Console(cfg ignitilog.Config) (slog.Handler, error) {
	return via(consoleBuild, cfg)
}

// via 复用 ignitilog.NewHandler 的 Config 归一化（Level 解析、Writer 默认、LevelVar），
// 让 JSON / Console 直接调用与经 NewHandler 调用行为一致。由此派生的 Flushable 按 Writer
// 能力适配，调用方经 NewHandler 时拿到的就是它，这里用不上。
func via(build func(ignitilog.Config) slog.Handler, cfg ignitilog.Config) (slog.Handler, error) {
	h, _, err := ignitilog.NewHandler(func(cfg ignitilog.Config) (slog.Handler, error) {
		return build(cfg), nil
	}, cfg)
	return h, err
}

// jsonBuild 把已归一化的 Config 接到 zerolog 的 JSON 输出（Writer、LevelVar 均非 nil）。
func jsonBuild(cfg ignitilog.Config) slog.Handler {
	// zerolog.New 的默认级别是 trace：级别门由 LevelVar 独占，logger 自身级别不参与。
	return newHandler(rszerolog.New(newLockWriter(cfg.Writer)), cfg)
}

// consoleBuild 把已归一化的 Config 接到 zerolog 的控制台输出。
func consoleBuild(cfg ignitilog.Config) slog.Handler {
	w := rszerolog.NewConsoleWriter(func(w *rszerolog.ConsoleWriter) {
		w.Out = newLockWriter(cfg.Writer)
		w.TimeFormat = time.RFC3339
		w.NoColor = true
	})
	return newHandler(rszerolog.New(w), cfg)
}

func newHandler(l rszerolog.Logger, cfg ignitilog.Config) slog.Handler {
	return handler{
		inner:     rszerolog.NewSlogHandler(l),
		lv:        cfg.LevelVar,
		addSource: cfg.AddSource,
	}
}

// handler 在 zerolog 官方 SlogHandler 外面补三件 Config 要求的事：
//   - 级别门读 LevelVar（zerolog logger 的级别是构造时定死的值，改不了）；
//   - AddSource 把记录自带的调用点渲染成 zerolog 惯例的 caller 字段；
//   - 组语义由这里持有：上游 SlogHandler 会把 WithGroup 之前 WithAttrs 的属性也塞进组里
//     （违反 slog 契约），所以不调用它的 WithGroup，而是按出现顺序记下组与组内预附属性，
//     每条记录重放成嵌套的 slog.Group 再交给上游展平。
type handler struct {
	inner     slog.Handler
	lv        *slog.LevelVar
	addSource bool
	// scoped 是 WithGroup 之后的状态，nil 表示没有打开的组。
	scoped []scopeElem
}

// scopeElem 是 WithGroup 之后按顺序记下的一步：打开一个组，或在当前组内预附一个属性。
type scopeElem struct {
	group string
	attr  slog.Attr
}

func (h handler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= h.lv.Level() && h.inner.Enabled(ctx, level)
}

func (h handler) Handle(ctx context.Context, r slog.Record) error {
	var caller *slog.Attr
	if h.addSource && r.PC != 0 {
		if frame, _ := runtime.CallersFrames([]uintptr{r.PC}).Next(); frame.PC != 0 && frame.File != "" {
			caller = &slog.Attr{Key: rszerolog.CallerFieldName,
				Value: slog.StringValue(rszerolog.CallerMarshalFunc(frame.PC, frame.File, frame.Line))}
		}
	}
	if len(h.scoped) == 0 {
		if caller != nil {
			r.AddAttrs(*caller)
		}
		return h.inner.Handle(ctx, r)
	}

	// 有打开的组：记录自带的属性与组内预附属性一起折叠成嵌套组，重放成一条新记录；
	// caller 属于记录本身而不是组，留在最外层。
	attrs := make([]slog.Attr, 0, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, a)
		return true
	})
	nr := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	nr.AddAttrs(nestScoped(h.scoped, attrs)...)
	if caller != nil {
		nr.AddAttrs(*caller)
	}
	return h.inner.Handle(ctx, nr)
}

// nestScoped 把打开的组与组内预附属性重放成嵌套的 slog.Group，记录自带的属性落在最内层。
// 既无预附属性也无记录属性的组整层省略（与标准库 handler、zapslog 一致）。
func nestScoped(scoped []scopeElem, record []slog.Attr) []slog.Attr {
	var names []string          // 打开的组名，由外到内
	levels := [][]slog.Attr{{}} // levels[i] 是组 names[i] 外面那一层直接持有的属性，levels[0] 是顶层
	for _, e := range scoped {
		if e.group != "" {
			names = append(names, e.group)
			levels = append(levels, nil)
			continue
		}
		i := len(levels) - 1
		levels[i] = append(levels[i], e.attr)
	}
	levels[len(levels)-1] = append(levels[len(levels)-1], record...)

	// 自内向外折叠：acc 是要放进下一个外层组里的属性。
	acc := levels[len(levels)-1]
	for i := len(names) - 1; i >= 0; i-- {
		if len(acc) == 0 {
			acc = levels[i]
			continue
		}
		acc = append(levels[i], slog.Attr{Key: names[i], Value: slog.GroupValue(acc...)})
	}
	return acc
}

func (h handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(h.scoped) == 0 {
		// 没有打开的组：属性留在顶层，直接交给上游保存。
		return handler{inner: h.inner.WithAttrs(attrs), lv: h.lv, addSource: h.addSource}
	}
	scoped := make([]scopeElem, len(h.scoped), len(h.scoped)+len(attrs))
	copy(scoped, h.scoped)
	for _, a := range attrs {
		scoped = append(scoped, scopeElem{attr: a})
	}
	return handler{inner: h.inner, lv: h.lv, addSource: h.addSource, scoped: scoped}
}

func (h handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h // slog 契约：空组名返回原 handler
	}
	scoped := make([]scopeElem, len(h.scoped), len(h.scoped)+1)
	copy(scoped, h.scoped)
	return handler{inner: h.inner, lv: h.lv, addSource: h.addSource,
		scoped: append(scoped, scopeElem{group: name})}
}

// lockWriter 串行化对 Config.Writer 的写：Config.Writer 只承诺是 io.Writer，不承诺并发安全
// （标准库 handler 自带锁，zerolog 不带）。
type lockWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func newLockWriter(w io.Writer) *lockWriter { return &lockWriter{w: w} }

func (l *lockWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
