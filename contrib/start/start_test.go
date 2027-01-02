package start_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	orbitlog "github.com/deeplooplabs/orbit/contrib/builtin/log"
	"github.com/deeplooplabs/orbit/contrib/start"
)

// ---- 测试辅助 ----

// flushFunc 是最小的 orbitlog.Flushable 实现。
type flushFunc func() error

func (f flushFunc) Flush() error { return f() }

// trace 按发生顺序记录事件（收尾路径上多个 goroutine 都会写）。
type trace struct {
	mu     sync.Mutex
	events []string
}

func (tr *trace) add(event string) {
	tr.mu.Lock()
	tr.events = append(tr.events, event)
	tr.mu.Unlock()
}

func (tr *trace) snapshot() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return append([]string(nil), tr.events...)
}

// namedCloser 是带名字（fmt.Stringer）的 closer：报错里的标签可断言。
type namedCloser struct {
	name string
	fn   func(ctx context.Context) error
}

func (c *namedCloser) Close(ctx context.Context) error { return c.fn(ctx) }
func (c *namedCloser) String() string                  { return c.name }

func traceCloser(tr *trace, name string) orbit.Closer {
	return &namedCloser{name: name, fn: func(context.Context) error {
		tr.add("close:" + name)
		return nil
	}}
}

// traceCleanup 是 Cleanup 形状（func()）的收尾，provider 交出的 cleanup 就是它。
func traceCleanup(tr *trace, name string) func() {
	return func() { tr.add("cleanup:" + name) }
}

// traceDrain 是 Drain 形状（func(context.Context) error）的摘流函数。
func traceDrain(tr *trace, name string) func(context.Context) error {
	return func(context.Context) error {
		tr.add("drain:" + name)
		return nil
	}
}

// slowCloser 不理 ctx，直到 release 被关闭才返回。
func slowCloser(name string, release <-chan struct{}) orbit.Closer {
	return &namedCloser{name: name, fn: func(context.Context) error {
		select {
		case <-release:
		case <-time.After(10 * time.Second):
		}
		return nil
	}}
}

// blockingUnit 的 Up 记录启动后阻塞到 ctx 取消，Down 记录关停。
func blockingUnit(tr *trace, name string, started chan<- struct{}) orbit.Unit {
	return orbit.NewUnit(
		func(ctx context.Context) error {
			tr.add("up:" + name)
			if started != nil {
				started <- struct{}{}
			}
			<-ctx.Done()
			return nil
		},
		func(context.Context) error {
			tr.add("down:" + name)
			return nil
		},
	)
}

// stubbornUnit 的 Up 不理 ctx，只认 release（用来试停止预算）。
func stubbornUnit(release <-chan struct{}) orbit.Unit {
	return orbit.UnitFunc(func(context.Context) error {
		<-release
		return nil
	})
}

// ---- 测试用的 starter ----
//
// starter 就是一个普通 provider：按类型拿到自己的配置段，在 Build 里向 Builder 登记。
// 配置段按类型找，所以每个测试 starter 用一个自己的配置段类型（泛型实例化的产物类型也因此各不相同）。

type (
	cfgA struct{ Addr string }
	cfgB struct{ DSN string }
	cfgC struct{}
)

// appCfg 是一份最小的应用配置：orbit 段内嵌 start.Config，三个 starter 的段并列。
type appCfg struct {
	start.Config `yaml:",inline"`
	A            cfgA `yaml:"a"`
	B            cfgB `yaml:"b"`
	C            cfgC `yaml:"c"`
}

// probe 是测试 starter 的产物：记下拿到的配置段、定制，以及 Build 是否跑过。
type probe[C any] struct {
	cfg   C
	opts  []string
	built bool
	build func(ctx context.Context, p *probe[C], b start.Builder) error
}

func (p *probe[C]) Build(ctx context.Context, b start.Builder) error {
	p.built = true
	if p.build != nil {
		return p.build(ctx, p, b)
	}
	return nil
}

// probeOption 是 starter 包自己命名的 Option 类型（具名类型，与官方 starter 的 Option 同形）。
type probeOption[C any] func(*probe[C])

// newProbe 返回一个测试 starter 的 provider，形状就是文档里写的那种：
// func New(cfg Config, b *start.Bootstrap, opts ...Option) (*Product, error)。
func newProbe[C any](build func(ctx context.Context, p *probe[C], b start.Builder) error) func(C, *start.Bootstrap, ...probeOption[C]) (*probe[C], error) {
	return func(cfg C, b *start.Bootstrap, opts ...probeOption[C]) (*probe[C], error) {
		p := &probe[C]{cfg: cfg, build: build}
		for _, opt := range opts {
			if opt != nil {
				opt(p)
			}
		}
		if err := p.Build(b.Context(), b); err != nil {
			return nil, err
		}
		return p, nil
	}
}

// tagWith 是测试用的定制：往产物上记一个标签，Build 里读得到。
func tagWith[C any](tag string) probeOption[C] {
	return func(p *probe[C]) { p.opts = append(p.opts, tag) }
}

// tagBuild 是把定制读出来的 Build：按顺序把标签记进 trace。
func tagBuild[C any](tr *trace) func(ctx context.Context, p *probe[C], b start.Builder) error {
	return func(_ context.Context, p *probe[C], _ start.Builder) error {
		for _, tag := range p.opts {
			tr.add("tag:" + tag)
		}
		return nil
	}
}

// biz 是业务组件的替身：它把 starter 的产物声明成参数，所以排在 starter 之后构造。
type biz struct{}

// newBoot 建一个日志进 discard 的 Bootstrap，并在测试结束时释放它。
func newBoot(t *testing.T, ctx context.Context, cfg any, opts ...start.Option) *start.Bootstrap {
	t.Helper()
	boot, abort, err := start.New(ctx, cfg, append([]start.Option{start.WithWriter(io.Discard)}, opts...)...)
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	t.Cleanup(abort)
	return boot
}

func cancellable() (context.Context, context.CancelFunc) {
	return context.WithCancel(context.Background())
}

func runInBackground(boot *start.Bootstrap, opts ...orbit.Option) <-chan error {
	done := make(chan error, 1)
	go func() { done <- boot.Run(opts...) }()
	return done
}

func waitRun(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("Run() 10s 内没有返回")
		return nil
	}
}

// waitStarted 等到 Run 真正启动了 unit。
func waitStarted(t *testing.T, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("unit 10s 内没有启动")
	}
}

// flushWriter 记录 Flush 调用；orbitlog 的 Flushable 会落到它的 Flush。
type flushWriter struct {
	tr  *trace
	buf bytes.Buffer
}

func (w *flushWriter) Write(p []byte) (int, error) { return w.buf.Write(p) }
func (w *flushWriter) Flush() error {
	w.tr.add("flush")
	return nil
}

func equal(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func catchPanic(fn func()) (r any) {
	defer func() { r = recover() }()
	fn()
	return nil
}

// ---- New：入参校验与日志 ----

func TestNew_RejectsBadContext(t *testing.T) {
	var nilCtx context.Context // 故意传 nil：New 必须拒绝
	boot, abort, err := start.New(nilCtx, start.Config{})
	if err == nil || err.Error() != "start: nil context" {
		t.Errorf("New(nil) = %v, want start: nil context", err)
	}
	if boot != nil || abort != nil {
		t.Errorf("New(nil) = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
	}

	ctx, cancel := cancellable()
	cancel()
	_, _, err = start.New(ctx, start.Config{})
	if !errors.Is(err, context.Canceled) || err.Error() != "start: context canceled" {
		t.Errorf("New(已取消的 ctx) = %v, want start: context canceled", err)
	}
}

func TestNew_ValidatesConfig(t *testing.T) {
	cases := []struct {
		name string
		cfg  start.Config
		want string
	}{
		{"drain_timeout", start.Config{DrainTimeout: -1}, "start: drain_timeout must not be negative, got -1ns"},
		{"drain_func_timeout", start.Config{DrainFuncTimeout: -time.Second}, "start: drain_func_timeout must not be negative, got -1s"},
		{"shutdown_timeout", start.Config{ShutdownTimeout: -time.Second}, "start: shutdown_timeout must not be negative, got -1s"},
		{"close_timeout", start.Config{CloseTimeout: -time.Second}, "start: close_timeout must not be negative, got -1s"},
		{"health.check_timeout", start.Config{Health: start.HealthConfig{CheckTimeout: -time.Second}}, "start: health.check_timeout must not be negative, got -1s"},
		{"logging.level", start.Config{Logging: start.LoggingConfig{Level: "traxe"}}, `start: logging: log: unrecognized level "traxe"`},
		{"logging.format", start.Config{Logging: start.LoggingConfig{Format: "xml"}}, `start: logging: unknown format "xml" (available: json, text)`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			boot, abort, err := start.New(context.Background(), c.cfg)
			if err == nil || err.Error() != c.want {
				t.Errorf("New() = %v\nwant %s", err, c.want)
			}
			if boot != nil || abort != nil {
				t.Errorf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
			}
		})
	}
}

func TestNew_Logging(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name       string
		logging    start.LoggingConfig
		log        func(l *slog.Logger)
		debugOn    bool
		wantSubstr string
	}{
		{"默认：info 级别、text 格式", start.LoggingConfig{}, func(l *slog.Logger) { l.Info("hello") }, false, "level=INFO msg=hello"},
		{"json 格式", start.LoggingConfig{Format: "json"}, func(l *slog.Logger) { l.Info("hello") }, false, `"msg":"hello"`},
		{"debug 级别", start.LoggingConfig{Level: "debug"}, func(l *slog.Logger) { l.Info("hello") }, true, "level=INFO msg=hello"},
		{"级别大小写不敏感、忽略首尾空白", start.LoggingConfig{Level: " ERROR "}, func(l *slog.Logger) { l.Error("hello") }, false, "level=ERROR msg=hello"},
		{"附带源码位置", start.LoggingConfig{AddSource: true}, func(l *slog.Logger) { l.Info("hello") }, false, "start_test.go:"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var buf bytes.Buffer
			boot, abort, err := start.New(ctx, start.Config{Logging: c.logging}, start.WithWriter(&buf))
			if err != nil {
				t.Fatalf("New() = %v", err)
			}
			defer abort()

			if got := boot.Logger().Enabled(ctx, slog.LevelDebug); got != c.debugOn {
				t.Errorf("Debug 级别可用 = %v, want %v", got, c.debugOn)
			}
			c.log(boot.Logger())
			out := buf.String()
			if !strings.Contains(out, c.wantSubstr) {
				t.Errorf("日志输出 = %q, want 含 %q", out, c.wantSubstr)
			}
		})
	}
}

// LevelVar 是日志器级别的动态来源：logging.level 写进它，运行期改它就是改应用日志的级别。
func TestNew_LevelVar(t *testing.T) {
	ctx := context.Background()

	t.Run("自建：logging.level 写进它，运行期可改", func(t *testing.T) {
		boot, abort, err := start.New(ctx, start.Config{Logging: start.LoggingConfig{Level: "error"}})
		if err != nil {
			t.Fatalf("New() = %v", err)
		}
		defer abort()
		lv := boot.LevelVar()
		if lv == nil {
			t.Fatal("LevelVar() = nil")
		}
		if got := lv.Level(); got != slog.LevelError {
			t.Errorf("logging.level: error 之后 LevelVar().Level() = %v, want LevelError", got)
		}
		if boot.Logger().Enabled(ctx, slog.LevelInfo) {
			t.Error("error 级别下 Info 不该可用")
		}
		lv.Set(slog.LevelDebug)
		if !boot.Logger().Enabled(ctx, slog.LevelDebug) {
			t.Error("改了 LevelVar 之后 Debug 应当可用：日志器与 LevelVar 是同一个来源")
		}
	})

	t.Run("WithLevelVar：取到的就是传入的那个", func(t *testing.T) {
		lv := new(slog.LevelVar)
		boot, abort, err := start.New(ctx, start.Config{Logging: start.LoggingConfig{Level: "warn"}}, start.WithLevelVar(lv))
		if err != nil {
			t.Fatalf("New() = %v", err)
		}
		defer abort()
		if boot.LevelVar() != lv {
			t.Error("LevelVar() 与 WithLevelVar 传入的不是同一个")
		}
		if got := lv.Level(); got != slog.LevelWarn {
			t.Errorf("logging.level: warn 之后 LevelVar().Level() = %v, want LevelWarn", got)
		}
	})
}

// ---- 配置段：按类型找，必须恰好一处 ----

// start.Config 段与 starter 的配置段走同一条规则。这里是 start.Config 段的落点。
func TestNew_FindsConfigSection(t *testing.T) {
	want := start.Config{Logging: start.LoggingConfig{Level: "warn"}, CloseTimeout: 3 * time.Second}
	type orbitInline struct { // 未导出类型的内嵌结构体：yaml:",inline" 的常见写法
		start.Config
	}
	type inline struct {
		start.Config
	}
	type viaPointer struct {
		Orbit struct{ Config *start.Config }
	}

	ok := []struct {
		name string
		cfg  any
	}{
		{"内嵌在 orbit 段里", struct {
			Orbit struct{ start.Config }
		}{struct{ start.Config }{want}}},
		{"整份配置以指针传入", &struct{ Orbit struct{ start.Config } }{struct{ start.Config }{want}}},
		{"配置本身就是 start.Config", want},
		{"经未导出类型的内嵌结构体", struct{ inline }{inline{want}}},
		{"经非 nil 指针字段", viaPointer{struct{ Config *start.Config }{&want}}},
	}
	for _, c := range ok {
		t.Run(c.name, func(t *testing.T) {
			boot, abort, err := start.New(context.Background(), c.cfg)
			if err != nil {
				t.Fatalf("New() = %v", err)
			}
			defer abort()
			if boot.Config() != want {
				t.Errorf("Config() = %+v, want %+v", boot.Config(), want)
			}
		})
	}

	bad := []struct {
		name string
		cfg  any
		want string
	}{
		{"nil", nil, "start: config: cfg is nil"},
		{"非结构体", 42, "start: config: cfg must be a struct or a pointer to a struct, got int"},
		{"nil 指针", (*struct{ start.Config })(nil), "start: config: cfg is a nil pointer"},
		{"一处都没有", struct{ Name string }{}, "start: config has no start.Config section: embed it in your orbit section (start.Config `yaml:\",inline\"`)"},
		{"只藏在未导出的具名字段里", struct{ hidden start.Config }{}, "start: config has no start.Config section: embed it in your orbit section (start.Config `yaml:\",inline\"`)"},
		{"指针字段为 nil", viaPointer{}, "start: config has no start.Config section: embed it in your orbit section (start.Config `yaml:\",inline\"`)"},
		{"两处", struct {
			X start.Config
			Y start.Config
		}{}, "start: config: found 2 sections of type start.Config (X, Y); exactly one is allowed"},
		{"只出现在 map 里", struct {
			M map[string]start.Config
		}{}, "start: config: type start.Config appears only inside a map or slice (M); declare one field of that type instead"},
	}
	for _, c := range bad {
		t.Run(c.name, func(t *testing.T) {
			boot, abort, err := start.New(context.Background(), c.cfg)
			if err == nil || err.Error() != c.want {
				t.Errorf("New() = %v\nwant %s", err, c.want)
			}
			if boot != nil || abort != nil {
				t.Errorf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
			}
		})
	}
}

// 指针成环的配置不会让查找打转：深度有上限。
func TestSections_StopsOnCycles(t *testing.T) {
	type ring struct {
		Next *ring
		A    *cfgA
	}
	r := &ring{}
	r.Next = r // 自环
	starter := newProbe[cfgA](nil)

	t.Run("环里没有要找的段：按找不到返回", func(t *testing.T) {
		_, _, err := start.New(context.Background(), struct {
			start.Config
			R *ring
		}{R: r}, start.WithWriter(io.Discard), start.Provide(starter))
		if err == nil || !strings.Contains(err.Error(), "no section of that type in the config") {
			t.Errorf("New() = %v, want 配置段找不到的错误（且查找要能结束）", err)
		}
	})

	t.Run("段在环的外面：照常找到", func(t *testing.T) {
		boot := newBoot(t, context.Background(), struct {
			start.Config
			A cfgA
			R *ring
		}{A: cfgA{Addr: ":83"}, R: r}, start.Provide(starter))
		if got := start.Resolve[*probe[cfgA]](boot).cfg; got != (cfgA{Addr: ":83"}) {
			t.Errorf("starter 拿到的配置段 = %+v", got)
		}
	})

	t.Run("段只在环里：每一圈都算一处，按歧义报错", func(t *testing.T) {
		r.A = &cfgA{Addr: ":84"}
		defer func() { r.A = nil }()
		_, _, err := start.New(context.Background(), struct {
			start.Config
			R *ring
		}{R: r}, start.WithWriter(io.Discard), start.Provide(starter))
		if err == nil || !strings.Contains(err.Error(), "exactly one is allowed") {
			t.Errorf("New() = %v, want 歧义错误", err)
		}
	})
}

// ---- starter：就是一个普通 provider ----

// starter 在 Build 里拿到的是 Bootstrap 自己：五个取值方法与 Bootstrap 一致，登记也在 Build 里做。
// New 返回时 starter 已经建好，Run 的启动日志列出装配了什么。
func TestStarter_BuildGetsTheBuilder(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	var buf bytes.Buffer
	cfg := appCfg{A: cfgA{Addr: ":8080"}, B: cfgB{DSN: "dsn"}}
	started := make(chan struct{}, 1)

	// Build 里能拿到的五样东西，连同 New 的 ctx。
	var seen struct {
		ctx     context.Context
		logger  *slog.Logger
		level   *slog.LevelVar
		health  *orbit.Health
		emitter *orbit.Emitter
		cfg     start.Config
	}
	first := newProbe[cfgA](func(ctx context.Context, _ *probe[cfgA], b start.Builder) error {
		seen.ctx, seen.logger, seen.level = ctx, b.Logger(), b.LevelVar()
		seen.health, seen.emitter, seen.cfg = b.Health(), b.Emitter(), b.Config()
		tr.add("build:first")
		return b.Unit("worker", blockingUnit(tr, "worker", started))
	})
	second := newProbe[cfgB](func(context.Context, *probe[cfgB], start.Builder) error {
		tr.add("build:second")
		return nil
	})
	boot, abort, err := start.New(ctx, cfg, start.WithWriter(&buf), start.Provide(first, second))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort()

	// New 返回时 starter 已经建好：Build 按登记顺序跑完，各拿到自己那一段配置。
	if got := fmt.Sprint(tr.snapshot()); got != "[build:first build:second]" {
		t.Errorf("Build 顺序 = %s, want 按声明顺序", got)
	}
	if seen.ctx != boot.Context() || seen.logger == nil || seen.logger != boot.Logger() || seen.level != boot.LevelVar() ||
		seen.health != boot.Health() || seen.emitter != boot.Emitter() || seen.cfg != boot.Config() {
		t.Errorf("Builder 的取值方法与 Bootstrap 的不一致：%+v", seen)
	}
	p := start.Resolve[*probe[cfgA]](boot)
	if !p.built || p.cfg != cfg.A {
		t.Errorf("first 的产物 = %+v, want 已 Build、拿着 A 段", p)
	}
	if q := start.Resolve[*probe[cfgB]](boot); !q.built || q.cfg != cfg.B {
		t.Errorf("second 的产物 = %+v, want 已 Build、拿着 B 段", q)
	}

	done := runInBackground(boot, orbit.WithSignals())
	waitStarted(t, started)
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	if out := buf.String(); !strings.Contains(out, "start: assembled") || !strings.Contains(out, "units=1") {
		t.Errorf("日志 = %q, want 含 assembled 与 units=1", out)
	}
}

// 定制是 []Option 的 provider：starter 的 ...Option 拿到它，按书写顺序作用在产物上，Build 之前生效。
// 没登记 []Option 时可变参数传空。
func TestStarter_OptionsComeFromAProvider(t *testing.T) {
	tr := &trace{}
	boot := newBoot(t, context.Background(), appCfg{}, start.Provide(
		newProbe[cfgA](tagBuild[cfgA](tr)),
		start.Value([]probeOption[cfgA]{tagWith[cfgA]("one"), nil, tagWith[cfgA]("two")}),
	))
	if got := fmt.Sprint(tr.snapshot()); got != "[tag:one tag:two]" {
		t.Errorf("Build 看到的定制 = %s, want [tag:one tag:two]（nil 被跳过、顺序不变）", got)
	}
	if p := start.Resolve[*probe[cfgA]](boot); len(p.opts) != 2 {
		t.Errorf("产物的定制 = %v, want 两个", p.opts)
	}

	tr2 := &trace{}
	newBoot(t, context.Background(), appCfg{}, start.Provide(newProbe[cfgA](tagBuild[cfgA](tr2))))
	if got := fmt.Sprint(tr2.snapshot()); got != "[]" {
		t.Errorf("没有 []Option 的 provider 时 Build 看到的定制 = %s, want 空", got)
	}
}

// New 成功返回之后、Run 之前退出：New 返回的 cleanup 回滚 provider 登记的资源，之后 Run 什么都不做。
func TestAbort_BeforeRunRollsBack(t *testing.T) {
	tr := &trace{}
	w := &flushWriter{tr: tr}
	boot, abort, err := start.New(context.Background(), appCfg{}, start.WithWriter(w), start.Provide(
		newProbe[cfgA](func(_ context.Context, _ *probe[cfgA], b start.Builder) error {
			return b.Closer(traceCloser(tr, "pool"))
		}),
	))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	abort() // defer abort()：Run 之前退出 run()
	abort() // 幂等：既不重复回滚也不重复刷出
	want := []string{"close:pool", "flush"}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("abort() 的回滚 = %v, want %v", got, want)
	}
	if err := boot.Run(); !errors.Is(err, start.ErrSealed) || err.Error() != "start: bootstrap is sealed: aborted" {
		t.Errorf("Abort 之后 Run() = %v, want aborted", err)
	}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("Abort 之后 Run 重复执行了收尾：%v", got)
	}
}

// ---- Run 与收尾 ----

// 收尾表只有一条规则：按登记逆序。正常关停（内核执行）与回滚（Abort 执行）都适用，
// 所以写在 starter 之后的 Cleanup 抢在 starter 登记的资源之前——业务组件先于它用到的连接池收尾。
func TestRun_CloseOrderIsReverseRegistration(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	w := &flushWriter{tr: tr}
	started := make(chan struct{}, 1)
	boot, abort, err := start.New(ctx, appCfg{}, start.WithWriter(w), start.Provide(
		newProbe[cfgA](func(_ context.Context, _ *probe[cfgA], b start.Builder) error {
			return b.Closer(traceCloser(tr, "pool"))
		}),
		// 业务组件：把 starter 的产物声明成参数，排在它之后构造，登记自己的资源与 unit。
		func(_ *probe[cfgA], b *start.Bootstrap) error {
			if err := b.Closer(traceCloser(tr, "cache")); err != nil {
				return err
			}
			if err := b.Cleanup(traceCleanup(tr, "wire")); err != nil {
				return err
			}
			return b.Unit("worker", blockingUnit(tr, "worker", started))
		},
	))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort()

	done := runInBackground(boot, orbit.WithSignals())
	waitStarted(t, started)
	if state := boot.Health().State(); state != orbit.StateRunning {
		t.Errorf("运行中 Health.State() = %v, want StateRunning", state)
	}
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}

	// unit 停止 → 逆序收尾 → 最后刷日志。
	want := []string{"up:worker", "down:worker", "cleanup:wire", "close:cache", "close:pool", "flush"}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("收尾顺序 = %v, want %v", got, want)
	}

	// Run 之后再登记一律拒绝。
	if err := boot.Cleanup(traceCleanup(tr, "late")); !errors.Is(err, start.ErrSealed) || err.Error() != "start: bootstrap is sealed: Run has been called" {
		t.Errorf("Run 之后 Cleanup() = %v, want ErrSealed", err)
	}
	if err := boot.Run(); !errors.Is(err, start.ErrSealed) {
		t.Errorf("第二次 Run() = %v, want ErrSealed", err)
	}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("封口后的调用有副作用：%v", got)
	}

	// New 返回的 cleanup 在 Run 之后只负责再刷一次日志（Run 返回后写的退出日志也要落盘）。
	abort()
	if got := tr.snapshot(); !equal(got, append(want, "flush")) {
		t.Errorf("Run 之后 abort() = %v, want 只多一次 flush", got)
	}
}

// 回滚走的是同一张表、同一个逆序：Abort 回滚整张表；启动前 ctx 就取消时内核不碰 closer，
// Bootstrap 补关的顺序也与正常关停一致。
func TestRollback_MatchesRunCloseOrder(t *testing.T) {
	// 装配一张典型的收尾表：starter 的资源、业务 closer、provider 交出的 cleanup。
	providers := func(tr *trace) []any {
		return []any{
			newProbe[cfgA](func(_ context.Context, _ *probe[cfgA], b start.Builder) error {
				return b.Closer(traceCloser(tr, "pool"))
			}),
			func(_ *probe[cfgA], b *start.Bootstrap) (*biz, func(), error) {
				if err := b.Closer(traceCloser(tr, "cache")); err != nil {
					return nil, nil, err
				}
				return &biz{}, traceCleanup(tr, "wire"), nil
			},
		}
	}
	want := []string{"cleanup:wire", "close:cache", "close:pool"}

	t.Run("Abort 回滚整张表", func(t *testing.T) {
		tr := &trace{}
		boot := newBoot(t, context.Background(), appCfg{}, start.Provide(providers(tr)...))
		if err := boot.Abort(); err != nil {
			t.Fatalf("Abort() = %v", err)
		}
		if got := tr.snapshot(); !equal(got, want) {
			t.Errorf("Abort 的回滚 = %v, want %v", got, want)
		}
	})

	t.Run("启动前取消时补关", func(t *testing.T) {
		// orbit.Run 在启动前发现 ctx 已取消会直接返回、不碰 closer；Bootstrap 的收尾要把它们补上。
		ctx, cancel := cancellable()
		tr := &trace{}
		boot := newBoot(t, ctx, appCfg{}, start.Provide(append(providers(tr),
			func(b *start.Bootstrap) error { return b.Unit("worker", blockingUnit(tr, "worker", nil)) },
		)...))

		cancel()
		err := waitRun(t, runInBackground(boot, orbit.WithSignals()))
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run() = %v, want context.Canceled", err)
		}
		if got := tr.snapshot(); !equal(got, want) {
			t.Errorf("启动前取消的收尾 = %v, want %v（unit 没启动，closer 被补关）", got, want)
		}
	})
}

func TestRun_NoUnits(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	boot := newBoot(t, ctx, start.Config{}, start.Provide(
		func(b *start.Bootstrap) error { return b.Cleanup(traceCleanup(tr, "a1")) },
	))

	err := waitRun(t, runInBackground(boot))
	if !errors.Is(err, orbit.ErrNoUnits) {
		t.Fatalf("Run() = %v, want ErrNoUnits", err)
	}
	if want := "orbit: no units: register one from a provider (Bootstrap.Unit)"; err.Error() != want {
		t.Errorf("Run() = %q\nwant %q", err, want)
	}
	if got := tr.snapshot(); !equal(got, []string{"cleanup:a1"}) {
		t.Errorf("没有 unit 时收尾仍应执行，得到 %v", got)
	}
}

func TestRun_FinishBudget(t *testing.T) {
	// close_timeout 同时是 Run 返回后收尾的预算：卡住的条目超时记错，之后的条目不再执行。
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	ctx, cancel := cancellable()
	tr := &trace{}
	boot := newBoot(t, ctx, start.Config{CloseTimeout: 40 * time.Millisecond}, start.Provide(
		func(b *start.Bootstrap) error {
			for _, name := range []string{"fastest", "fast"} {
				if err := b.Closer(traceCloser(tr, name)); err != nil {
					return err
				}
			}
			return b.Closer(slowCloser("slow", release))
		},
	))
	cancel() // 内核直接早退，整张表留给 Run 之后的收尾

	err := waitRun(t, runInBackground(boot))
	msg := err.Error()
	for _, want := range []string{
		"start: closer 2 (slow): did not finish within budget: context deadline exceeded",
		"start: closer 1 (fast): skipped because close budget exhausted",
		"start: closer 0 (fastest): skipped because close budget exhausted",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("Run() = %q\nwant 含 %q", msg, want)
		}
	}
	if strings.Contains(msg, "flush logs") {
		t.Errorf("Run() = %q, 日志刷出另有一份预算，不该被收尾拖垮", msg)
	}
	if got := tr.snapshot(); len(got) != 0 {
		t.Errorf("收尾执行了 %v, want 都没有执行（逆序第一个就卡住了）", got)
	}
}

func TestRun_FinishPanicRecovered(t *testing.T) {
	ctx, cancel := cancellable()
	tr := &trace{}
	boot := newBoot(t, ctx, start.Config{}, start.Provide(
		func(b *start.Bootstrap) error {
			if err := b.Closer(traceCloser(tr, "c1")); err != nil {
				return err
			}
			return b.Cleanup(func() { panic("bang") })
		},
	))
	cancel()

	err := waitRun(t, runInBackground(boot))
	msg := err.Error()
	if !strings.Contains(msg, ": panicked: bang\n") {
		t.Errorf("Run() = %q, want panic 转成的错误", msg)
	}
	if !strings.Contains(msg, "goroutine ") || !strings.Contains(msg, "TestRun_FinishPanicRecovered") {
		t.Errorf("Run() = %q, want 带堆栈", msg)
	}
	if !strings.Contains(msg, "start: closer 1 (") {
		t.Errorf("Run() = %q, want 条目带 closer 标签", msg)
	}
	// 出错的条目不挡住排在它后面的收尾。
	if got := tr.snapshot(); !equal(got, []string{"close:c1"}) {
		t.Errorf("收尾执行了 %v, want [close:c1]", got)
	}
}

func TestAbort_ReportsErrorsAndLogs(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	var buf bytes.Buffer
	nope := errors.New("nope")
	boot, abort, err := start.New(ctx, start.Config{}, start.WithWriter(&buf), start.Provide(
		func(b *start.Bootstrap) error {
			if err := b.Closer(&namedCloser{name: "db", fn: func(context.Context) error { return nope }}); err != nil {
				return err
			}
			return b.Closer(&namedCloser{name: "broken", fn: func(context.Context) error { panic("oops") }})
		},
	))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort()

	err = boot.Abort()
	msg := err.Error()
	for _, want := range []string{
		"start: closer 1 (broken): panicked: oops",
		"start: closer 0 (db): nope",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("Abort() = %q\nwant 含 %q", msg, want)
		}
	}
	if !errors.Is(err, nope) {
		t.Errorf("Abort() = %v, want errors.Is 能找到 closer 的错误", err)
	}
	// New 返回的 cleanup 不返回错误：同样的错误要能在日志里看到。
	if out := buf.String(); !strings.Contains(out, "start: rollback failed") {
		t.Errorf("日志 = %q, want 含 rollback failed", out)
	}
}

func failingClose(context.Context) error { return errors.New("close failed") }
func panicCleanup()                      { panic("cleanup failed") }

func TestAbort_LabelsEntries(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	boot := newBoot(t, ctx, start.Config{}, start.Provide(
		func(b *start.Bootstrap) error {
			// orbit.CloseFunc 适配的 closer：标签是函数名。
			if err := b.Closer(orbit.CloseFunc(failingClose)); err != nil {
				return err
			}
			// Cleanup 登记的函数不返回 error，只有 panic 才会进到报错里；标签同样是函数名。
			if err := b.Cleanup(panicCleanup); err != nil {
				return err
			}
			// 普通类型：标签是类型名。
			return b.Closer(orbitlog.Closer{F: flushFunc(func() error { return errors.New("flush failed") })})
		},
	))

	err := boot.Abort()
	msg := err.Error()
	for _, want := range []string{
		"start: closer 1 (github.com/deeplooplabs/orbit/contrib/start_test.panicCleanup): panicked: cleanup failed",
		"start: closer 0 (github.com/deeplooplabs/orbit/contrib/start_test.failingClose): close failed",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("Abort() = %q\nwant 含 %q", msg, want)
		}
	}
	if !strings.Contains(msg, "start: closer 2 (log.Closer): flush failed") {
		t.Errorf("Abort() = %q, want 含 log.Closer 的类型名标签", msg)
	}
}

func TestRun_AbortDuringRunIsNoop(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	aborted := make(chan error, 1)
	var boot *start.Bootstrap
	inUnit := orbit.NewUnit(
		func(ctx context.Context) error {
			// 另一个 goroutine 在运行期回滚：必须 no-op，收尾仍由 Run 统一做。
			aborted <- boot.Abort()
			<-ctx.Done()
			return nil
		},
		func(context.Context) error { return nil },
	)
	boot = newBoot(t, ctx, start.Config{}, start.Provide(
		func(b *start.Bootstrap) error {
			if err := b.Closer(traceCloser(tr, "c1")); err != nil {
				return err
			}
			return b.Unit("worker", inUnit)
		},
	))

	done := runInBackground(boot, orbit.WithSignals())
	select {
	case err := <-aborted:
		if err != nil {
			t.Errorf("运行期 Abort() = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("unit 10s 内没有调用 Abort")
	}
	if got := tr.snapshot(); len(got) != 0 {
		t.Fatalf("运行期 Abort 动了收尾表：%v", got)
	}
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	if got := tr.snapshot(); !equal(got, []string{"close:c1"}) {
		t.Errorf("closer 执行了 %v, want 恰好一次", got)
	}
}

// ---- 登记校验 ----

func TestRegistration_Validation(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	started := make(chan struct{}, 1)

	// 登记只在装配期间有效：校验全部在一个动作函数里做。
	var got struct {
		emptyName, nilUnit, dupUnit             error
		nilCloser, nilCleanup, nilDrain         error
		checkOK, checkEmpty, checkNil, checkDup error
	}
	boot := newBoot(t, ctx, start.Config{}, start.Provide(
		func(b *start.Bootstrap) error {
			noop := orbit.UnitFunc(func(context.Context) error { return nil })
			got.emptyName = b.Unit("", noop)
			got.nilUnit = b.Unit("w", nil)
			if err := b.Unit("w", noop); err != nil {
				return err
			}
			got.dupUnit = b.Unit("w", noop)

			// nil closer / nil 函数被跳过，不算错误。
			got.nilCloser = b.Closer(nil, nil)
			got.nilCleanup = b.Cleanup(nil, nil)
			got.nilDrain = b.Drain(nil)

			// Check 的语义同 orbit.Health.Register。
			ok := func(context.Context) error { return nil }
			got.checkOK = b.Check("db", ok)
			got.checkEmpty = b.Check("", ok)
			got.checkNil = b.Check("db", nil)
			got.checkDup = b.Check("db", ok)

			return b.Unit("runs", blockingUnit(tr, "runs", started))
		},
	))

	if got.emptyName == nil || got.emptyName.Error() != "start: unit name is empty" {
		t.Errorf("Unit(空名字) = %v", got.emptyName)
	}
	if got.nilUnit == nil || got.nilUnit.Error() != `start: unit "w" is nil` {
		t.Errorf("Unit(nil) = %v", got.nilUnit)
	}
	if got.dupUnit == nil || got.dupUnit.Error() != `start: duplicate unit name "w"` {
		t.Errorf("Unit(重名) = %v", got.dupUnit)
	}
	if got.nilCloser != nil {
		t.Errorf("Closer(nil) = %v", got.nilCloser)
	}
	if got.nilCleanup != nil {
		t.Errorf("Cleanup(nil) = %v", got.nilCleanup)
	}
	if got.nilDrain != nil {
		t.Errorf("Drain(nil) = %v", got.nilDrain)
	}
	if got.checkOK != nil {
		t.Errorf("Check() = %v", got.checkOK)
	}
	if got.checkEmpty == nil || got.checkEmpty.Error() != "orbit: health check name is empty" {
		t.Errorf("Check(空名字) = %v", got.checkEmpty)
	}
	if got.checkNil == nil || got.checkNil.Error() != `orbit: health check "db" is nil` {
		t.Errorf("Check(nil) = %v", got.checkNil)
	}
	if got.checkDup == nil || got.checkDup.Error() != `orbit: duplicate health check "db"` {
		t.Errorf("Check(重名) = %v", got.checkDup)
	}

	// 非法登记不留副作用：只登记了 unit w、runs 与检查 db。
	done := runInBackground(boot, orbit.WithSignals())
	waitStarted(t, started)
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	if got := tr.snapshot(); !equal(got, []string{"up:runs", "down:runs"}) {
		t.Errorf("只有合法登记进了 Run，得到 %v", got)
	}
}

// ---- Run 把配置传给内核 ----

func TestRun_DrainHealthAndEmitter(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	started := make(chan struct{}, 1)
	appStarting := make(chan struct{}, 1)
	unhealthy := errors.New("db down")
	boot := newBoot(t, ctx, start.Config{}, start.Provide(
		func(b *start.Bootstrap) error {
			if err := b.Drain(func(context.Context) error { tr.add("drain"); return nil }); err != nil {
				return err
			}
			if err := b.Check("db", func(context.Context) error { return unhealthy }); err != nil {
				return err
			}
			b.Emitter().AppStarting().Subscribe(func(context.Context, orbit.AppStartingEvent) { appStarting <- struct{}{} })
			return b.Unit("worker", blockingUnit(tr, "worker", started))
		},
	))

	done := runInBackground(boot, orbit.WithSignals())
	waitStarted(t, started)
	if err := boot.Health().Check(ctx); !errors.Is(err, unhealthy) || !strings.HasPrefix(err.Error(), "db: ") {
		t.Errorf("Health.Check() = %v, want 带名字前缀的检查错误", err)
	}
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}

	// 优雅关停：摘流动作执行；事件作用域就是 Bootstrap 的那个。
	if got := tr.snapshot(); !equal(got, []string{"up:worker", "drain", "down:worker"}) {
		t.Errorf("轨迹 = %v, want drain 在 Down 之前执行", got)
	}
	select {
	case <-appStarting:
	default:
		t.Error("没有经 Bootstrap 的 Emitter 收到 app.starting")
	}
	if state := boot.Health().State(); state != orbit.StateDraining {
		t.Errorf("关停后 Health.State() = %v, want StateDraining", state)
	}
}

func TestRun_ConfigBudgetsReachKernel(t *testing.T) {
	t.Run("shutdown_timeout 约束不退出的 unit", func(t *testing.T) {
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		ctx, cancel := cancellable()
		defer cancel()
		boot := newBoot(t, ctx, start.Config{ShutdownTimeout: 80 * time.Millisecond}, start.Provide(
			func(b *start.Bootstrap) error { return b.Unit("stubborn", stubbornUnit(release)) },
		))

		done := runInBackground(boot, orbit.WithSignals())
		cancel()
		begin := time.Now()
		err := waitRun(t, done)
		if err == nil {
			t.Fatal("Run() = nil, want unit 没退出的错误")
		}
		if elapsed := time.Since(begin); elapsed > 2*time.Second {
			t.Errorf("Run() 用了 %s, want 受 shutdown_timeout 约束", elapsed)
		}
	})

	t.Run("drain_func_timeout 约束卡住的摘流动作", func(t *testing.T) {
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		ctx, cancel := cancellable()
		defer cancel()
		tr := &trace{}
		started := make(chan struct{}, 1)
		boot := newBoot(t, ctx, start.Config{DrainFuncTimeout: 40 * time.Millisecond}, start.Provide(
			func(b *start.Bootstrap) error {
				if err := b.Drain(func(context.Context) error { <-release; return nil }); err != nil {
					return err
				}
				return b.Unit("worker", blockingUnit(tr, "worker", started))
			},
		))

		done := runInBackground(boot, orbit.WithSignals())
		waitStarted(t, started)
		cancel()
		begin := time.Now()
		// 摘流动作失败或超时只记日志，不影响 Run 的结果。
		if err := waitRun(t, done); err != nil {
			t.Fatalf("Run() = %v", err)
		}
		if elapsed := time.Since(begin); elapsed > 2*time.Second {
			t.Errorf("Run() 用了 %s, want 受 drain_func_timeout 约束", elapsed)
		}
	})
}
