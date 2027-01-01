package start_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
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

// traceCleanup 是 Cleanup 形状（func()）的收尾，Wire 的 cleanup 就是它。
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
// 配置段按类型找，所以测试里的每个 starter 用一个自己的配置段类型。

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
type probe struct {
	cfg   any
	tags  []string
	built bool
	build func(ctx context.Context, p *probe, b start.Builder) error
}

func (p *probe) Build(ctx context.Context, b start.Builder) error {
	p.built = true
	if p.build != nil {
		return p.build(ctx, p, b)
	}
	return nil
}

type probeBuild = func(ctx context.Context, p *probe, b start.Builder) error

// prober 返回一个名为 name 的测试 starter，配置段类型是 C。
func prober[C any](name string, build probeBuild) *start.Starter[C, *probe] {
	return start.NewStarter(name, func(cfg C) *probe { return &probe{cfg: cfg, build: build} }, (*probe).Build)
}

// stA / stB / stC 是用三个配置段类型的测试 starter。
func stA(name string, build probeBuild) *start.Starter[cfgA, *probe] {
	return prober[cfgA](name, build)
}
func stB(name string, build probeBuild) *start.Starter[cfgB, *probe] {
	return prober[cfgB](name, build)
}
func stC(name string, build probeBuild) *start.Starter[cfgC, *probe] {
	return prober[cfgC](name, build)
}

// tagWith 是测试用的定制：往产物上记一个标签，Build 里读得到。
func tagWith(tag string) func(*probe) {
	return func(p *probe) { p.tags = append(p.tags, tag) }
}

// tagBuild 是把定制读出来的 Build：按顺序把标签记进 trace。
func tagBuild(tr *trace) probeBuild {
	return func(_ context.Context, p *probe, _ start.Builder) error {
		for _, tag := range p.tags {
			tr.add("tag:" + tag)
		}
		return nil
	}
}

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

// ---- New：入参校验与日志 ----

func TestNew_RejectsBadContext(t *testing.T) {
	boot, abort, err := start.New(nil, start.Config{})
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

// starter 的配置段：声明 starter 时不指出它在哪，装配层在配置里按类型找。
func TestSections_StarterSectionsAreFoundByType(t *testing.T) {
	type inline struct {
		start.Config
		A cfgA
	}
	type nested struct {
		start.Config
		Orbit struct {
			Data struct{ A cfgA }
		}
	}
	deep := nested{}
	deep.Orbit.Data.A = cfgA{Addr: ":80"}

	missing := "start: a: config has no section of type " + reflect.TypeFor[cfgA]().String() +
		": add a field of that type to the config passed to start.New"
	typ := reflect.TypeFor[cfgA]().String()

	ok := []struct {
		name string
		cfg  any
		want cfgA
	}{
		{"嵌在任意深处", deep, cfgA{Addr: ":80"}},
		{"非 nil 指针字段", struct {
			start.Config
			A *cfgA
		}{A: &cfgA{Addr: ":81"}}, cfgA{Addr: ":81"}},
		{"经未导出类型的内嵌结构体", struct{ inline }{inline{A: cfgA{Addr: ":82"}}}, cfgA{Addr: ":82"}},
	}
	for _, c := range ok {
		t.Run(c.name, func(t *testing.T) {
			boot := newBoot(t, context.Background(), c.cfg, start.With(stA("a", nil)))
			if got := stA("a", nil).Get(boot).cfg; got != c.want {
				t.Errorf("starter 拿到的配置段 = %+v, want %+v", got, c.want)
			}
		})
	}

	bad := []struct {
		name string
		cfg  any
		want string
	}{
		{"一处都没有", struct{ start.Config }{}, missing},
		{"只藏在未导出的具名字段里", struct {
			start.Config
			a cfgA
		}{}, missing},
		{"指针字段为 nil", struct {
			start.Config
			A *cfgA
		}{}, missing},
		{"两处", struct {
			start.Config
			A  cfgA
			A2 cfgA
		}{}, "start: a: config: found 2 sections of type " + typ + " (A, A2); exactly one is allowed"},
		{"只出现在 map 里", struct {
			start.Config
			M map[string]cfgA
		}{}, "start: a: config: type " + typ + " appears only inside a map or slice (M); declare one field of that type instead"},
		{"只出现在切片里", struct {
			start.Config
			S []cfgA
		}{}, "start: a: config: type " + typ + " appears only inside a map or slice (S); declare one field of that type instead"},
	}
	for _, c := range bad {
		t.Run(c.name, func(t *testing.T) {
			boot, abort, err := start.New(context.Background(), c.cfg, start.WithWriter(io.Discard), start.With(stA("a", nil)))
			if err == nil || err.Error() != c.want {
				t.Errorf("New() = %v\nwant %s", err, c.want)
			}
			if boot != nil || abort != nil {
				t.Errorf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
			}

			// 之后经 Enable 启用的是同一套规则、同一句提示。
			boot2, abort2, err := start.New(context.Background(), c.cfg)
			if err != nil {
				t.Fatalf("New() = %v", err)
			}
			defer abort2()
			if _, err := stA("a", nil).Enable(boot2); err == nil || err.Error() != c.want {
				t.Errorf("Enable() = %v\nwant %s", err, c.want)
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

	t.Run("环里没有要找的段：按找不到返回", func(t *testing.T) {
		boot := newBoot(t, context.Background(), struct {
			start.Config
			R *ring
		}{R: r})
		if _, err := stA("a", nil).Enable(boot); err == nil || !strings.Contains(err.Error(), "config has no section of type") {
			t.Errorf("Enable() = %v, want 配置段找不到的错误（且查找要能结束）", err)
		}
	})

	t.Run("段在环的外面：照常找到", func(t *testing.T) {
		boot := newBoot(t, context.Background(), struct {
			start.Config
			A cfgA
			R *ring
		}{A: cfgA{Addr: ":83"}, R: r}, start.With(stA("a", nil)))
		if got := stA("a", nil).Get(boot).cfg; got != (cfgA{Addr: ":83"}) {
			t.Errorf("starter 拿到的配置段 = %+v", got)
		}
	})

	t.Run("段只在环里：每一圈都算一处，按歧义报错", func(t *testing.T) {
		r.A = &cfgA{Addr: ":84"}
		defer func() { r.A = nil }()
		boot, abort, err := start.New(context.Background(), struct {
			start.Config
			R *ring
		}{R: r})
		if err != nil {
			t.Fatalf("New() = %v", err)
		}
		defer abort()
		if _, err := stA("a", nil).Enable(boot); err == nil || !strings.Contains(err.Error(), "exactly one is allowed") {
			t.Errorf("Enable() = %v, want 歧义错误", err)
		}
	})
}

// ---- With：声明 ----

func TestWith_EnablesStartersInOrder(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	var buf bytes.Buffer
	cfg := appCfg{A: cfgA{Addr: ":8080"}, B: cfgB{DSN: "dsn"}}

	// Build 里能拿到的五样东西。
	var seen struct {
		logger  *slog.Logger
		level   *slog.LevelVar
		health  *orbit.Health
		emitter *orbit.Emitter
		cfg     start.Config
	}
	first := stA("first", func(_ context.Context, _ *probe, b start.Builder) error {
		seen.logger, seen.level, seen.health, seen.emitter, seen.cfg = b.Logger(), b.LevelVar(), b.Health(), b.Emitter(), b.Config()
		tr.add("build:first")
		return b.Unit("worker", blockingUnit(tr, "worker", nil))
	})
	second := stB("second", func(_ context.Context, _ *probe, _ start.Builder) error {
		tr.add("build:second")
		return nil
	})
	boot, abort, err := start.New(ctx, cfg, start.WithWriter(&buf), start.With(first, second))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort()

	// New 返回时 starter 已经建好：Build 按声明顺序跑完，各拿到自己那一段配置。
	if got := fmt.Sprint(tr.snapshot()); got != "[build:first build:second]" {
		t.Errorf("Build 顺序 = %s, want 按声明顺序", got)
	}
	if seen.logger == nil || seen.logger != boot.Logger() || seen.level != boot.LevelVar() ||
		seen.health != boot.Health() || seen.emitter != boot.Emitter() || seen.cfg != boot.Config() {
		t.Errorf("Builder 的取值方法与 Bootstrap 的不一致：%+v", seen)
	}
	p := first.Get(boot)
	if !p.built || p.cfg != cfg.A {
		t.Errorf("first.Get() = %+v, want 已 Build、拿着 A 段", p)
	}
	if q := second.Get(boot); !q.built || q.cfg != cfg.B {
		t.Errorf("second.Get() = %+v, want 已 Build、拿着 B 段", q)
	}
	if again := first.Get(boot); again != p {
		t.Error("Get() 两次返回的不是同一个产物")
	}

	started := make(chan struct{}, 1)
	if err := boot.Unit("observer", blockingUnit(tr, "observer", started)); err != nil {
		t.Fatalf("Unit() = %v", err)
	}
	done := runInBackground(boot, orbit.WithSignals())
	waitStarted(t, started)
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	// 启动日志列出启用了哪些 starter。
	if out := buf.String(); !strings.Contains(out, "start: assembled") || !strings.Contains(out, "first") || !strings.Contains(out, "second") {
		t.Errorf("日志 = %q, want 含 assembled 与两个 starter 的名字", out)
	}
}

// 多次 With 先后拼接；声明的顺序就是启用的顺序。
func TestWith_RepeatsInCallOrder(t *testing.T) {
	tr := &trace{}
	newBoot(t, context.Background(), appCfg{},
		start.With(stA("a", tagBuildNamed(tr, "a"))),
		start.With(stB("b", tagBuildNamed(tr, "b"))),
		start.With(stC("c", tagBuildNamed(tr, "c"))),
	)
	if got := fmt.Sprint(tr.snapshot()); got != "[build:a build:b build:c]" {
		t.Errorf("Build 顺序 = %s, want [build:a build:b build:c]", got)
	}
}

func tagBuildNamed(tr *trace, name string) probeBuild {
	return func(context.Context, *probe, start.Builder) error {
		tr.add("build:" + name)
		return nil
	}
}

// 定制在 Build 之前、按书写顺序作用在产物上；With 返回副本，原声明不被修改。
func TestWith_AppliesCustomizersBeforeBuild(t *testing.T) {
	ctx := context.Background()
	tr := &trace{}
	base := stA("tagged", tagBuild(tr))

	boot, abort, err := start.New(ctx, appCfg{}, start.WithWriter(io.Discard), start.With(base.With(nil, tagWith("one"), tagWith("two"))))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort()
	if got := fmt.Sprint(tr.snapshot()); got != "[tag:one tag:two]" {
		t.Errorf("Build 看到的定制 = %s, want [tag:one tag:two]（nil 被跳过、顺序不变）", got)
	}
	if p := base.Get(boot); len(p.tags) != 2 {
		t.Errorf("产物的定制 = %v, want 两个", p.tags)
	}

	// 原声明没被带上定制：在另一个 Bootstrap 里启用它，Build 看不到任何标签。
	_, abort2, err := start.New(ctx, appCfg{}, start.WithWriter(io.Discard), start.With(base))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort2()
	if got := fmt.Sprint(tr.snapshot()); got != "[tag:one tag:two]" {
		t.Errorf("原声明被 With 改动了：第二次 Build 多看到了标签，轨迹 = %s", got)
	}
}

// probeOption 是 starter 包自己命名的 Option 类型（具名类型，与官方 starter 的 Option 同形）。
type probeOption func(*probe)

// WithOptions 收一个具名的 Option 切片：按条件拼出来的选项、要转发的 opts ...Option 都能交给 starter，
// 效果与逐个传给 Starter.With 相同。
func TestWithOptions_AcceptsASliceOfNamedOptions(t *testing.T) {
	tr := &trace{}
	base := stA("tagged", tagBuild(tr))
	var opts []probeOption // 按条件拼出来的选项
	opts = append(opts, probeOption(tagWith("one")), nil, tagWith("two"))

	boot, abort, err := start.New(context.Background(), appCfg{}, start.WithWriter(io.Discard), start.With(start.WithOptions(base, opts...)))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort()
	if got := fmt.Sprint(tr.snapshot()); got != "[tag:one tag:two]" {
		t.Errorf("Build 看到的定制 = %s, want [tag:one tag:two]（nil 被跳过、顺序不变）", got)
	}
	if p := base.Get(boot); len(p.tags) != 2 {
		t.Errorf("产物的定制 = %v, want 两个", p.tags)
	}

	// 没拼出任何选项：就是不带定制——之后仍可以经 Enable 带定制启用，报的是“已启用”的冲突。
	var none []probeOption
	boot2, abort2, err := start.New(context.Background(), appCfg{}, start.WithWriter(io.Discard), start.With(start.WithOptions(base, none...)))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort2()
	_, err = base.With(tagWith("late")).Enable(boot2)
	want := `start: tagged: already enabled; pass its options where it is first enabled`
	if err == nil || err.Error() != want {
		t.Errorf("Enable() = %v\nwant %s", err, want)
	}
	if p := base.Get(boot2); len(p.tags) != 0 {
		t.Errorf("产物的定制 = %v, want 一个都没有", p.tags)
	}
}

func TestWith_RejectsNilStarter(t *testing.T) {
	var typed *start.Starter[cfgA, *probe]
	for name, opts := range map[string][]start.Option{
		"nil":      {start.With(nil)},
		"类型化的 nil": {start.With(typed)},
	} {
		boot, abort, err := start.New(context.Background(), appCfg{}, append([]start.Option{start.WithWriter(io.Discard)}, opts...)...)
		if err == nil || err.Error() != "start: With: starter is nil" {
			t.Errorf("%s：New() = %v, want start: With: starter is nil", name, err)
		}
		if boot != nil || abort != nil {
			t.Errorf("%s：New() = %v, cleanup 非 nil = %v, want nil, nil", name, boot, abort != nil)
		}
	}
}

func TestWith_RejectsDuplicateDeclaration(t *testing.T) {
	boot, abort, err := start.New(context.Background(), appCfg{}, start.With(stA("same", nil), stB("same", nil)))
	if err == nil || err.Error() != `start: starter "same" is declared twice` {
		t.Errorf("New() = %v, want declared twice", err)
	}
	if boot != nil || abort != nil {
		t.Errorf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
	}
}

// 声明里有起不来的 starter：New 不返回 Bootstrap，已建好的资源在 New 里就按逆序回滚完。
func TestWith_FailureInsideNewRollsBack(t *testing.T) {
	tr := &trace{}
	w := &flushWriter{tr: tr}
	ok := stA("first", func(_ context.Context, _ *probe, b start.Builder) error {
		if err := b.Closer(traceCloser(tr, "c1"), traceCloser(tr, "c2")); err != nil {
			return err
		}
		return b.Cleanup(traceCleanup(tr, "a1"))
	})
	boom := errors.New("boom")
	bad := stB("second", func(context.Context, *probe, start.Builder) error { return boom })
	never := stC("third", tagBuildNamed(tr, "third"))

	boot, abort, err := start.New(context.Background(), appCfg{}, start.WithWriter(w), start.With(ok, bad, never))
	if err == nil || err.Error() != "start: second: boom" || !errors.Is(err, boom) {
		t.Fatalf("New() = %v, want start: second: boom（且 errors.Is 能找到原因）", err)
	}
	if boot != nil || abort != nil {
		t.Fatalf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
	}
	// 后面的 starter 没有再启用；已登记的按逆序回滚，日志刷出在最后。
	want := []string{"cleanup:a1", "close:c2", "close:c1", "flush"}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("New 里的回滚 = %v, want %v", got, want)
	}
}

// 回滚自己出的错与原因一起返回。
func TestWith_RollbackErrorsJoinTheCause(t *testing.T) {
	nope := errors.New("nope")
	boom := errors.New("boom")
	_, _, err := start.New(context.Background(), appCfg{},
		start.With(
			stA("first", func(_ context.Context, _ *probe, b start.Builder) error {
				return b.Closer(&namedCloser{name: "db", fn: func(context.Context) error { return nope }})
			}),
			stB("second", func(context.Context, *probe, start.Builder) error { return boom }),
		),
	)
	for _, want := range []string{"start: second: boom", "start: closer 0 (db): nope"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("New() = %v\nwant 含 %q", err, want)
		}
	}
	if !errors.Is(err, boom) || !errors.Is(err, nope) {
		t.Errorf("New() = %v, want errors.Is 找得到两个错误", err)
	}
}

// 配置结构不对（某个段找不到、有歧义）在构造任何东西之前就报错：不会有监听开了一半又关掉。
func TestWith_ConfigStructureErrorsComeFirst(t *testing.T) {
	tr := &trace{}
	_, _, err := start.New(context.Background(), struct {
		start.Config
		A cfgA
	}{}, // 有 cfgA 段，没有 cfgC 段
		start.With(stA("a", tagBuildNamed(tr, "a")), stC("c", tagBuildNamed(tr, "c"))))
	want := "start: c: config has no section of type " + reflect.TypeFor[cfgC]().String() +
		": add a field of that type to the config passed to start.New"
	if err == nil || err.Error() != want {
		t.Errorf("New() = %v\nwant %s", err, want)
	}
	if got := tr.snapshot(); len(got) != 0 {
		t.Errorf("配置结构出错时不该构造任何 starter，已 Build %v", got)
	}
}

// New 成功返回之后、Run 之前退出：New 返回的 cleanup 回滚声明的 starter 登记的资源。
func TestWith_AbortBeforeRunRollsBackDeclaredStarters(t *testing.T) {
	tr := &trace{}
	w := &flushWriter{tr: tr}
	_, abort, err := start.New(context.Background(), appCfg{}, start.WithWriter(w),
		start.With(stA("db", func(_ context.Context, _ *probe, b start.Builder) error {
			return b.Closer(traceCloser(tr, "pool"))
		})))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	abort() // defer abort()：Run 之前退出 run()
	abort() // 幂等：既不重复回滚也不重复刷出
	want := []string{"close:pool", "flush"}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("abort() 的回滚 = %v, want %v", got, want)
	}
}

// ---- Enable：声明之外单独启用（Wire 的 Provide 走它） ----

func TestEnable_FailureSealsWithoutRollbackThenAbortRollsBackLIFO(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	boot := newBoot(t, ctx, appCfg{})

	ok := stA("first", func(_ context.Context, _ *probe, b start.Builder) error {
		if err := b.Closer(traceCloser(tr, "c1"), nil, traceCloser(tr, "c2")); err != nil {
			return err
		}
		return b.Cleanup(traceCleanup(tr, "a1"), nil)
	})
	boom := errors.New("boom")
	bad := stB("second", func(context.Context, *probe, start.Builder) error { return boom })
	never := stC("third", tagBuildNamed(tr, "third"))

	if _, err := ok.Enable(boot); err != nil {
		t.Fatalf("Enable(first) = %v", err)
	}
	_, err := bad.Enable(boot)
	if err == nil || err.Error() != "start: second: boom" || !errors.Is(err, boom) {
		t.Fatalf("Enable() = %v, want start: second: boom（且 errors.Is 能找到原因）", err)
	}
	if got := tr.snapshot(); len(got) != 0 {
		t.Errorf("Enable 失败后不该回滚，已执行 %v", got)
	}

	// 封口：之后的装配一律拒绝，错误里带着原因。
	sealed := "start: bootstrap is sealed after a failed Enable: start: second: boom"
	for name, attempt := range map[string]func() error{
		"Enable":   func() error { _, err := never.Enable(boot); return err },
		"Unit":     func() error { return boot.Unit("w", orbit.UnitFunc(func(context.Context) error { return nil })) },
		"Closer":   func() error { return boot.Closer(traceCloser(tr, "x")) },
		"Cleanup":  func() error { return boot.Cleanup(traceCleanup(tr, "x")) },
		"Drain":    func() error { return boot.Drain(traceDrain(tr, "drain")) },
		"Check":    func() error { return boot.Check("x", func(context.Context) error { return nil }) },
		"unit 重名前": func() error { return boot.Unit("", nil) },
	} {
		if err := attempt(); !errors.Is(err, start.ErrSealed) || err.Error() != sealed {
			t.Errorf("封口后 %s() = %v\nwant %s", name, err, sealed)
		}
	}
	if got := tr.snapshot(); len(got) != 0 {
		t.Errorf("封口后的登记调用不该有副作用，已执行 %v", got)
	}

	// Abort 逆序回滚整张表，只做一次。
	if err := boot.Abort(); err != nil {
		t.Fatalf("Abort() = %v", err)
	}
	want := []string{"cleanup:a1", "close:c2", "close:c1"}
	if got := tr.snapshot(); !equal(got, want) {
		t.Fatalf("Abort 的回滚顺序 = %v, want %v", got, want)
	}
	if err := boot.Abort(); err != nil {
		t.Errorf("第二次 Abort() = %v, want nil", err)
	}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("重复 Abort 重复执行了收尾：%v", got)
	}

	// 封口原因变成 aborted；Run 什么都不做。
	if _, err := ok.Enable(boot); !errors.Is(err, start.ErrSealed) || err.Error() != "start: bootstrap is sealed: aborted" {
		t.Errorf("Abort 之后 Enable() = %v, want aborted", err)
	}
	if err := boot.Run(); !errors.Is(err, start.ErrSealed) {
		t.Errorf("Abort 之后 Run() = %v, want ErrSealed", err)
	}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("Abort 之后 Run 重复执行了收尾：%v", got)
	}
}

// 幂等：已启用且这次没带定制，返回同一个产物（声明在 start.With 里的 starter 可以再被 Provide 投影）。
// 已启用又带了新的定制是冲突：报错并封口，不静默丢掉定制。
func TestEnable_IsIdempotentUntilCustomized(t *testing.T) {
	ctx := context.Background()
	declared := stA("declared", tagBuild(&trace{}))

	t.Run("不带定制：返回同一个产物", func(t *testing.T) {
		boot := newBoot(t, ctx, appCfg{}, start.With(declared))
		p, err := declared.Enable(boot)
		if err != nil {
			t.Fatalf("Enable() = %v", err)
		}
		if p != declared.Get(boot) {
			t.Error("再次 Enable 返回的不是同一个产物")
		}
	})

	t.Run("带了定制再启用：冲突", func(t *testing.T) {
		boot := newBoot(t, ctx, appCfg{}, start.With(declared))
		_, err := declared.With(tagWith("late")).Enable(boot)
		want := "start: declared: already enabled; pass its options where it is first enabled"
		if err == nil || err.Error() != want {
			t.Fatalf("Enable() = %v\nwant %s", err, want)
		}
		if _, err := declared.Enable(boot); !errors.Is(err, start.ErrSealed) {
			t.Error("冲突之后 Bootstrap 没有封口")
		}
	})

	t.Run("先带定制启用，再不带定制：仍是同一个产物", func(t *testing.T) {
		boot := newBoot(t, ctx, appCfg{})
		if _, err := declared.With(tagWith("first")).Enable(boot); err != nil {
			t.Fatalf("Enable() = %v", err)
		}
		p, err := declared.Enable(boot)
		if err != nil || len(p.tags) != 1 {
			t.Errorf("Enable() = %+v, %v, want 带着一个定制的同一个产物", p, err)
		}
	})
}

func TestEnable_PanicsBecomeErrors(t *testing.T) {
	cases := []struct {
		name string
		st   *start.Starter[cfgA, *probe]
		want string
	}{
		{"Build", stA("risky", func(context.Context, *probe, start.Builder) error { panic("kaboom") }),
			"start: risky: Build panicked: kaboom\n"},
		{"new", start.NewStarter("risky", func(cfgA) *probe { panic("kaboom") }, (*probe).Build),
			"start: risky: new panicked: kaboom\n"},
		{"定制", stA("risky", nil).With(func(*probe) { panic("kaboom") }),
			"start: risky: customize panicked: kaboom\n"},
	}
	for _, c := range cases {
		t.Run(c.name+"：经 Enable", func(t *testing.T) {
			boot := newBoot(t, context.Background(), appCfg{})
			_, err := c.st.Enable(boot)
			if err == nil || !strings.HasPrefix(err.Error(), c.want) {
				t.Errorf("Enable() = %q, want %q", err, c.want)
			}
			if !strings.Contains(err.Error(), "goroutine ") {
				t.Errorf("Enable() = %q, want 带堆栈", err)
			}
			if !errors.Is(boot.Unit("w", nil), start.ErrSealed) {
				t.Error("panic 之后 Bootstrap 没有封口")
			}
		})
		t.Run(c.name+"：经 start.With", func(t *testing.T) {
			boot, abort, err := start.New(context.Background(), appCfg{}, start.WithWriter(io.Discard), start.With(c.st))
			if err == nil || !strings.HasPrefix(err.Error(), c.want) {
				t.Errorf("New() = %q, want %q", err, c.want)
			}
			if boot != nil || abort != nil {
				t.Errorf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
			}
		})
	}
}

func TestEnable_RejectsBadStarter(t *testing.T) {
	t.Run("Build 里再 Enable（重入）", func(t *testing.T) {
		boot := newBoot(t, context.Background(), appCfg{})
		inner := stB("inner", nil)
		outer := stA("outer", func(_ context.Context, _ *probe, _ start.Builder) error {
			_, err := inner.Enable(boot)
			return err
		})
		_, err := outer.Enable(boot)
		want := "start: outer: start: Enable is already running on this bootstrap"
		if err == nil || err.Error() != want {
			t.Errorf("Enable() = %v\nwant %s", err, want)
		}
	})

	t.Run("Build 里取没启用的 starter 的产物：panic 转成错误", func(t *testing.T) {
		boot := newBoot(t, context.Background(), appCfg{})
		outer := stA("outer", func(_ context.Context, _ *probe, _ start.Builder) error {
			stB("inner", nil).Get(boot)
			return nil
		})
		_, err := outer.Enable(boot)
		want := "start: outer: Build panicked: start: starter \"inner\" is not enabled: declare it in start.With or call Enable first\n"
		if err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Errorf("Enable() = %q\nwant 前缀 %q", err, want)
		}
	})

	t.Run("nil Bootstrap", func(t *testing.T) {
		if _, err := stA("x", nil).Enable(nil); err == nil || err.Error() != "start: Enable: bootstrap is nil" {
			t.Errorf("Enable(nil) = %v", err)
		}
	})

	t.Run("new 返回 nil 产物", func(t *testing.T) {
		boot := newBoot(t, context.Background(), appCfg{})
		nilProduct := start.NewStarter("nil", func(cfgA) *probe { return nil }, (*probe).Build)
		if _, err := nilProduct.Enable(boot); err == nil || err.Error() != "start: nil: new returned a nil product" {
			t.Errorf("Enable() = %v", err)
		}
	})
}

func TestGet_PanicsWhenNotEnabled(t *testing.T) {
	boot := newBoot(t, context.Background(), appCfg{}, start.With(stA("a", nil)))

	want := `start: starter "nope" is not enabled: declare it in start.With or call Enable first`
	if r := catchPanic(func() { stA("nope", nil).Get(boot) }); r != want {
		t.Errorf("Get(没启用) panic = %v\nwant %s", r, want)
	}
	if r := catchPanic(func() { stA("a", nil).Get(nil) }); r != "start: Get: bootstrap is nil" {
		t.Errorf("Get(nil) panic = %v", r)
	}
	if p := stA("a", nil).Get(boot); !p.built {
		t.Error("Get() 返回的产物还没 Build")
	}
}

// starter 的名字在 Bootstrap 里唯一：另一个同名、产物类型不同的声明来占用它，不返回错的对象，直接说明。
func TestStarter_NameIsUniquePerBootstrap(t *testing.T) {
	type other struct{}
	alien := start.NewStarter("a", func(cfgA) *other { return &other{} }, func(*other, context.Context, start.Builder) error { return nil })

	boot := newBoot(t, context.Background(), appCfg{}, start.With(stA("a", nil)))
	// 报错里说的是"已经启用着的那个"产物的类型。
	want := `start: starter "a" is enabled with a different product type *start_test.probe`
	if r := catchPanic(func() { _, _ = alien.Enable(boot) }); r != want {
		t.Errorf("同名 starter 的 Enable() panic = %v\nwant %s", r, want)
	}
	if r := catchPanic(func() { alien.Get(boot) }); r != want {
		t.Errorf("同名 starter 的 Get() panic = %v\nwant %s", r, want)
	}

	// 换一个 Bootstrap 先启用它："a" 就归它，原来那个声明的 Get 同样说清楚。
	boot2 := newBoot(t, context.Background(), appCfg{})
	if _, err := alien.Enable(boot2); err != nil {
		t.Fatalf("Enable() = %v", err)
	}
	want2 := `start: starter "a" is enabled with a different product type *start_test.other`
	if r := catchPanic(func() { stA("a", nil).Get(boot2) }); r != want2 {
		t.Errorf("Get() panic = %v\nwant %s", r, want2)
	}
}

func catchPanic(fn func()) (r any) {
	defer func() { r = recover() }()
	fn()
	return nil
}

// ---- Run 与收尾 ----

// 收尾表只有一条规则：按登记逆序。正常关停（内核执行）与回滚（Abort 执行）都适用，
// 所以写在 starter 之后的 Cleanup 抢在 starter 登记的资源之前——业务组件先于它用到的连接池收尾。
func TestRun_CloseOrderIsReverseRegistration(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	w := &flushWriter{tr: tr}
	boot, abort, err := start.New(ctx, appCfg{}, start.WithWriter(w), start.With(stA("db", func(_ context.Context, _ *probe, b start.Builder) error {
		return b.Closer(traceCloser(tr, "pool"))
	})))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort()

	if err := boot.Closer(traceCloser(tr, "cache")); err != nil {
		t.Fatalf("Closer() = %v", err)
	}
	if err := boot.Cleanup(traceCleanup(tr, "wire")); err != nil {
		t.Fatalf("Cleanup() = %v", err)
	}
	started := make(chan struct{}, 1)
	if err := boot.Unit("worker", blockingUnit(tr, "worker", started)); err != nil {
		t.Fatalf("Unit() = %v", err)
	}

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
	// 装配一张典型的收尾表：starter 的资源、业务 closer、Wire 的 cleanup。
	build := func(t *testing.T, boot *start.Bootstrap, tr *trace) {
		t.Helper()
		if _, err := stA("db", func(_ context.Context, _ *probe, b start.Builder) error {
			return b.Closer(traceCloser(tr, "pool"))
		}).Enable(boot); err != nil {
			t.Fatalf("Enable() = %v", err)
		}
		if err := boot.Closer(traceCloser(tr, "cache")); err != nil {
			t.Fatalf("Closer() = %v", err)
		}
		if err := boot.Cleanup(traceCleanup(tr, "wire")); err != nil {
			t.Fatalf("Cleanup() = %v", err)
		}
	}
	want := []string{"cleanup:wire", "close:cache", "close:pool"}

	t.Run("Abort 回滚整张表", func(t *testing.T) {
		tr := &trace{}
		boot := newBoot(t, context.Background(), appCfg{})
		build(t, boot, tr)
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
		boot := newBoot(t, ctx, appCfg{})
		build(t, boot, tr)
		if err := boot.Unit("worker", blockingUnit(tr, "worker", nil)); err != nil {
			t.Fatalf("Unit() = %v", err)
		}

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

// 调用方没检查 Enable 的错误就直接 Run：回滚已建好的资源，返回 Enable 记下的那个错误。
func TestRun_AfterFailedEnableRollsBackAndReturnsCause(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	boot := newBoot(t, ctx, appCfg{})

	boom := errors.New("boom")
	if _, err := stA("first", func(_ context.Context, _ *probe, b start.Builder) error {
		return b.Closer(traceCloser(tr, "c1"))
	}).Enable(boot); err != nil {
		t.Fatalf("Enable(first) = %v", err)
	}
	if _, err := stB("second", func(context.Context, *probe, start.Builder) error { return boom }).Enable(boot); err == nil {
		t.Fatal("Enable(second) = nil, want error")
	}

	if err := waitRun(t, runInBackground(boot)); !errors.Is(err, boom) || err.Error() != "start: second: boom" {
		t.Errorf("Run() = %v, want Enable 的错误", err)
	}
	if got := tr.snapshot(); !equal(got, []string{"close:c1"}) {
		t.Errorf("Run 的回滚 = %v, want [close:c1]", got)
	}
}

func TestRun_NoUnits(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	boot := newBoot(t, ctx, start.Config{})
	if err := boot.Cleanup(traceCleanup(tr, "a1")); err != nil {
		t.Fatalf("Cleanup() = %v", err)
	}

	err := waitRun(t, runInBackground(boot))
	if !errors.Is(err, orbit.ErrNoUnits) {
		t.Fatalf("Run() = %v, want ErrNoUnits", err)
	}
	if want := "orbit: no units: register one with Bootstrap.Unit or a starter"; err.Error() != want {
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
	boot := newBoot(t, ctx, start.Config{CloseTimeout: 40 * time.Millisecond})
	for _, name := range []string{"fastest", "fast"} {
		if err := boot.Closer(traceCloser(tr, name)); err != nil {
			t.Fatalf("Closer() = %v", err)
		}
	}
	if err := boot.Closer(slowCloser("slow", release)); err != nil {
		t.Fatalf("Closer() = %v", err)
	}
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
	boot := newBoot(t, ctx, start.Config{})
	if err := boot.Closer(traceCloser(tr, "c1")); err != nil {
		t.Fatalf("Closer() = %v", err)
	}
	if err := boot.Cleanup(func() { panic("bang") }); err != nil {
		t.Fatalf("Cleanup() = %v", err)
	}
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
	boot, abort, err := start.New(ctx, start.Config{}, start.WithWriter(&buf))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	defer abort()

	if err := boot.Closer(&namedCloser{name: "db", fn: func(context.Context) error { return nope }}); err != nil {
		t.Fatalf("Closer() = %v", err)
	}
	if err := boot.Closer(&namedCloser{name: "broken", fn: func(context.Context) error { panic("oops") }}); err != nil {
		t.Fatalf("Closer() = %v", err)
	}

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
	// Wire 的 cleanup 不返回错误：同样的错误要能在日志里看到。
	if out := buf.String(); !strings.Contains(out, "start: rollback failed") {
		t.Errorf("日志 = %q, want 含 rollback failed", out)
	}
}

func TestAbort_LabelsEntries(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	boot := newBoot(t, ctx, start.Config{})

	// orbit.CloseFunc 适配的 closer：标签是函数名。
	_ = boot.Closer(orbit.CloseFunc(func(context.Context) error {
		return errors.New("close failed")
	}))
	// Cleanup 登记的函数不返回 error，只有 panic 才会进到报错里；标签同样是函数名。
	_ = boot.Cleanup(func() { panic("cleanup failed") })
	// 普通类型：标签是类型名。
	_ = boot.Closer(orbitlog.Closer{F: flushFunc(func() error { return errors.New("flush failed") })})

	err := boot.Abort()
	msg := err.Error()
	for _, want := range []string{
		"start: closer 1 (github.com/deeplooplabs/orbit/contrib/start_test.TestAbort_LabelsEntries.func2): panicked: cleanup failed",
		"start: closer 0 (github.com/deeplooplabs/orbit/contrib/start_test.TestAbort_LabelsEntries.func1): close failed",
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
	boot := newBoot(t, ctx, start.Config{})
	if err := boot.Closer(traceCloser(tr, "c1")); err != nil {
		t.Fatalf("Closer() = %v", err)
	}
	aborted := make(chan error, 1)
	inUnit := orbit.NewUnit(
		func(ctx context.Context) error {
			// 另一个 goroutine 在运行期回滚：必须 no-op，收尾仍由 Run 统一做。
			aborted <- boot.Abort()
			<-ctx.Done()
			return nil
		},
		func(context.Context) error { return nil },
	)
	if err := boot.Unit("worker", inUnit); err != nil {
		t.Fatalf("Unit() = %v", err)
	}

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
	boot := newBoot(t, ctx, start.Config{})

	noop := orbit.UnitFunc(func(context.Context) error { return nil })
	if err := boot.Unit("", noop); err == nil || err.Error() != "start: unit name is empty" {
		t.Errorf("Unit(空名字) = %v", err)
	}
	if err := boot.Unit("w", nil); err == nil || err.Error() != `start: unit "w" is nil` {
		t.Errorf("Unit(nil) = %v", err)
	}
	if err := boot.Unit("w", noop); err != nil {
		t.Fatalf("Unit() = %v", err)
	}
	if err := boot.Unit("w", noop); err == nil || err.Error() != `start: duplicate unit name "w"` {
		t.Errorf("Unit(重名) = %v", err)
	}

	// nil closer / nil 函数被跳过，不算错误。
	if err := boot.Closer(nil, nil); err != nil {
		t.Errorf("Closer(nil) = %v", err)
	}
	if err := boot.Cleanup(nil, nil); err != nil {
		t.Errorf("Cleanup(nil) = %v", err)
	}
	if err := boot.Drain(nil); err != nil {
		t.Errorf("Drain(nil) = %v", err)
	}

	// Check 的语义同 orbit.Health.Register。
	ok := func(context.Context) error { return nil }
	if err := boot.Check("db", ok); err != nil {
		t.Fatalf("Check() = %v", err)
	}
	if err := boot.Check("", ok); err == nil || err.Error() != "orbit: health check name is empty" {
		t.Errorf("Check(空名字) = %v", err)
	}
	if err := boot.Check("db", nil); err == nil || err.Error() != `orbit: health check "db" is nil` {
		t.Errorf("Check(nil) = %v", err)
	}
	if err := boot.Check("db", ok); err == nil || err.Error() != `orbit: duplicate health check "db"` {
		t.Errorf("Check(重名) = %v", err)
	}

	// 非法登记不留副作用：只登记了 unit w 与检查 db。
	started := make(chan struct{}, 1)
	if err := boot.Unit("runs", blockingUnit(tr, "runs", started)); err != nil {
		t.Fatalf("Unit() = %v", err)
	}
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
	boot := newBoot(t, ctx, start.Config{})
	if err := boot.Drain(func(context.Context) error {
		tr.add("drain")
		return nil
	}); err != nil {
		t.Fatalf("Drain() = %v", err)
	}
	unhealthy := errors.New("db down")
	if err := boot.Check("db", func(context.Context) error { return unhealthy }); err != nil {
		t.Fatalf("Check() = %v", err)
	}
	started := make(chan struct{}, 1)
	appStarting := make(chan struct{}, 1)
	boot.Emitter().AppStarting().Subscribe(func(context.Context, orbit.AppStartingEvent) { appStarting <- struct{}{} })
	if err := boot.Unit("worker", blockingUnit(tr, "worker", started)); err != nil {
		t.Fatalf("Unit() = %v", err)
	}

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
		boot := newBoot(t, ctx, start.Config{ShutdownTimeout: 80 * time.Millisecond})
		if err := boot.Unit("stubborn", stubbornUnit(release)); err != nil {
			t.Fatalf("Unit() = %v", err)
		}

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
		boot := newBoot(t, ctx, start.Config{DrainFuncTimeout: 40 * time.Millisecond})
		if err := boot.Drain(func(context.Context) error { <-release; return nil }); err != nil {
			t.Fatalf("Drain() = %v", err)
		}
		started := make(chan struct{}, 1)
		tr := &trace{}
		if err := boot.Unit("worker", blockingUnit(tr, "worker", started)); err != nil {
			t.Fatalf("Unit() = %v", err)
		}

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

// ---- starter 定义与业务组件登记 ----

func TestNewStarter_PanicsOnBadArguments(t *testing.T) {
	for name, call := range map[string]func(){
		"空名字":       func() { stA("", nil) },
		"nil new":   func() { start.NewStarter[cfgA, *probe]("x", nil, (*probe).Build) },
		"nil build": func() { start.NewStarter("x", func(cfgA) *probe { return &probe{} }, nil) },
		"配置段是接口": func() {
			start.NewStarter[any, *probe]("x", func(any) *probe { return &probe{} }, (*probe).Build)
		},
	} {
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Errorf("%s：NewStarter 没有 panic", name)
				}
			}()
			call()
		}()
	}
	if s := stA("x", nil); s.Name() != "x" {
		t.Errorf("Name() = %q", s.Name())
	}
}

// store 是业务组件的替身；newStore 是它的构造函数，Wire provider 的形状 (T, func(), error)。
type store struct{ name string }

func newStore(tr *trace) (*store, func(), error) {
	return &store{name: "kv"}, traceCleanup(tr, "wire"), nil
}

// Attach 登记 Wire 形状构造函数的收尾：登记在 starter 之后，收尾时抢在它们之前。
func TestAttach(t *testing.T) {
	ctx := context.Background()

	t.Run("登记 cleanup", func(t *testing.T) {
		tr := &trace{}
		w := &flushWriter{tr: tr}
		boot, abort, err := start.New(ctx, appCfg{}, start.WithWriter(w), start.With(stA("db", func(_ context.Context, _ *probe, b start.Builder) error {
			return b.Closer(traceCloser(tr, "pool"))
		})))
		if err != nil {
			t.Fatalf("New() = %v", err)
		}
		// 文档里写的就是这个形态：Wire 形状的构造函数 + 一句 Attach。
		s, closeStore, err := newStore(tr)
		if err := boot.Attach(closeStore, err); err != nil {
			t.Fatalf("Attach() = %v", err)
		}
		if s == nil || s.name != "kv" {
			t.Errorf("构造出来的组件 = %+v, want 原样可用", s)
		}
		abort()
		want := []string{"cleanup:wire", "close:pool", "flush"}
		if got := tr.snapshot(); !equal(got, want) {
			t.Errorf("回滚顺序 = %v, want %v", got, want)
		}
	})

	t.Run("构造出错：原样返回错误，不碰 cleanup", func(t *testing.T) {
		tr := &trace{}
		boot := newBoot(t, ctx, start.Config{})
		boom := errors.New("boom")
		if err := boot.Attach(traceCleanup(tr, "x"), boom); err != boom {
			t.Errorf("Attach(err) = %v, want 原错误", err)
		}
		if got := tr.snapshot(); len(got) != 0 {
			t.Errorf("构造出错时不该调 cleanup，执行了 %v", got)
		}
	})

	t.Run("nil cleanup 被跳过", func(t *testing.T) {
		boot := newBoot(t, ctx, start.Config{})
		if err := boot.Attach(nil, nil); err != nil {
			t.Errorf("Attach(nil cleanup) = %v", err)
		}
	})

	t.Run("Bootstrap 已封口：返回错误，并在这里把 cleanup 做掉", func(t *testing.T) {
		tr := &trace{}
		boot, abort, err := start.New(ctx, start.Config{})
		if err != nil {
			t.Fatalf("New() = %v", err)
		}
		abort()
		err = boot.Attach(traceCleanup(tr, "late"), nil)
		if !errors.Is(err, start.ErrSealed) {
			t.Errorf("Attach(封口后) = %v, want ErrSealed", err)
		}
		if got := tr.snapshot(); !equal(got, []string{"cleanup:late"}) {
			t.Errorf("封口后的 cleanup = %v, want 恰好执行一次", got)
		}
	})

	t.Run("nil Bootstrap", func(t *testing.T) {
		tr := &trace{}
		var boot *start.Bootstrap
		err := boot.Attach(traceCleanup(tr, "orphan"), nil)
		if err == nil || err.Error() != "start: Attach: bootstrap is nil" {
			t.Errorf("Attach(nil) = %v", err)
		}
		if got := tr.snapshot(); !equal(got, []string{"cleanup:orphan"}) {
			t.Errorf("nil Bootstrap 时的 cleanup = %v, want 在这里做掉", got)
		}
	})
}

func TestProjections(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	boot := newBoot(t, ctx, start.Config{})

	if start.Logger(boot) != boot.Logger() {
		t.Error("Logger(b) 与 b.Logger() 不是同一个")
	}
	if start.Health(boot) != boot.Health() {
		t.Error("Health(b) 与 b.Health() 不是同一个")
	}
	if start.Emitter(boot) != boot.Emitter() {
		t.Error("Emitter(b) 与 b.Emitter() 不是同一个")
	}
}
