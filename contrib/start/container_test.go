package start_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/start"
)

// ---- 测试用的 provider 与配置 ----

type (
	cCfg struct{ Addr string }
	cDSN struct{ DSN string }
	cDB  struct {
		dsn  string
		opts []string
	}
	cCache struct{ name string }
	cSvc   struct {
		db    *cDB
		cache *cCache
		log   *slog.Logger
	}
	cOpt func(*cDB)
)

// cRoot 是测试用的应用配置：start.Config 内嵌，各配置段并列。
type cRoot struct {
	start.Config `yaml:",inline"`
	A            cCfg
	DSN          cDSN
	Names        []string
	Level        string
}

func newCDB(cfg cDSN) *cDB              { return &cDB{dsn: cfg.DSN} }
func newCCache() *cCache                { return &cCache{name: "cache"} }
func newCDB2() *cDB                     { return &cDB{dsn: "second"} }
func cfgConsumer(a cCfg) *cDB           { return &cDB{dsn: a.Addr} }
func newLogger() *slog.Logger           { return slog.Default() }
func wantsHandler(h http.Handler) *cSvc { return &cSvc{} }
func strConsumer(s string) *cCache      { return &cCache{name: s} }
func ifaceConsumer(w io.Writer) *cCache { return &cCache{} }
func needsMissing(x *cMissing) *cSvc    { return &cSvc{} }

type (
	cMissing  struct{}
	cHandler  struct{ name string }
	cHandler2 struct{}
	cA        struct{}
	cB        struct{}
	cSelf     struct{}
	cOther    struct{}
)

func (h *cHandler) ServeHTTP(http.ResponseWriter, *http.Request)  {}
func (h *cHandler2) ServeHTTP(http.ResponseWriter, *http.Request) {}
func newCHandler() *cHandler                                      { return &cHandler{name: "h1"} }
func newCHandler2() *cHandler2                                    { return &cHandler2{} }
func newExactHandler() http.Handler                               { return &cHandler{name: "exact"} }
func cycA(b *cB) *cA                                              { return &cA{} }
func cycB(a *cA) *cB                                              { return &cB{} }
func selfSelf(x *cSelf) *cSelf                                    { return x }

// ---- 调用顺序 ----

// 被依赖的先调用；New 返回时登记的 provider 全部跑完，参数都注入了。
func TestProvide_CallsInDependencyOrder(t *testing.T) {
	tr := &trace{}
	// 登记顺序与依赖顺序相反：svc 先登记，但它依赖 db 与 cache。
	boot := newBoot(t, context.Background(), cRoot{DSN: cDSN{DSN: "main"}}, start.Provide(
		func(db *cDB, cache *cCache, logger *slog.Logger) *cSvc {
			tr.add("svc")
			return &cSvc{db: db, cache: cache, log: logger}
		},
		func(cfg cDSN) *cDB {
			tr.add("db")
			return &cDB{dsn: cfg.DSN}
		},
		func() *cCache {
			tr.add("cache")
			return &cCache{name: "cache"}
		},
	))

	if got := fmt.Sprint(tr.snapshot()); got != "[db cache svc]" {
		t.Errorf("调用顺序 = %s, want [db cache svc]（被依赖的先调用）", got)
	}
	svc := start.Resolve[*cSvc](boot)
	db, cache := start.Resolve[*cDB](boot), start.Resolve[*cCache](boot)
	if svc.db != db || svc.cache != cache || svc.log != boot.Logger() {
		t.Errorf("注入的不是图里的那些对象：%+v", svc)
	}
	if db.dsn != "main" {
		t.Errorf("db 拿到的配置段 = %q, want main", db.dsn)
	}
	if again := start.Resolve[*cSvc](boot); again != svc {
		t.Error("Resolve 两次返回的不是同一个产物")
	}
}

// 彼此没有依赖关系的按登记顺序；写多次 Provide 先后拼接。
func TestProvide_IndependentProvidersKeepRegistrationOrder(t *testing.T) {
	tr := &trace{}
	newBoot(t, context.Background(), cRoot{}, start.Provide(
		func() *cCache { tr.add("cache"); return &cCache{} },
	), start.Provide(
		func() *cOther { tr.add("other"); return &cOther{} },
	))
	if got := fmt.Sprint(tr.snapshot()); got != "[cache other]" {
		t.Errorf("调用顺序 = %s, want [cache other]（按登记顺序）", got)
	}
}

// 登记即启用：没有任何人依赖的 provider 也会被调用。
func TestProvide_CallsEveryRegisteredProvider(t *testing.T) {
	tr := &trace{}
	newBoot(t, context.Background(), cRoot{}, start.Provide(
		func() *cOther { tr.add("unused"); return &cOther{} },
	))
	if got := fmt.Sprint(tr.snapshot()); got != "[unused]" {
		t.Errorf("调用了 %s, want [unused]：登记了就要启用", got)
	}
}

// ---- 参数的来源 ----

func TestProvide_InjectsBuiltins(t *testing.T) {
	ctx := context.Background()
	var seen struct {
		ctx     context.Context
		boot    *start.Bootstrap
		logger  *slog.Logger
		level   *slog.LevelVar
		health  *orbit.Health
		emitter *orbit.Emitter
		cfg     start.Config
	}
	boot := newBoot(t, ctx, cRoot{Config: start.Config{CloseTimeout: 3 * time.Second}}, start.Provide(
		func(ctx context.Context, b *start.Bootstrap, l *slog.Logger, lv *slog.LevelVar, h *orbit.Health, e *orbit.Emitter, c start.Config) *cCache {
			seen.ctx, seen.boot, seen.logger, seen.level, seen.health, seen.emitter, seen.cfg = ctx, b, l, lv, h, e, c
			return &cCache{}
		},
	))
	if seen.ctx != ctx || seen.boot != boot || seen.logger != boot.Logger() || seen.level != boot.LevelVar() ||
		seen.health != boot.Health() || seen.emitter != boot.Emitter() || seen.cfg != boot.Config() {
		t.Errorf("注入的内置对象与 Bootstrap 的不一致：%+v", seen)
	}
	if boot.Context() != ctx {
		t.Error("Context() 不是 New 收到的那个 ctx")
	}
	if seen.cfg.CloseTimeout != 3*time.Second {
		t.Errorf("注入的 start.Config = %+v", seen.cfg)
	}
}

// 没有 provider 产出的参数从配置里按类型取：结构体、映射、切片、指针，嵌在任意深处都可以。
func TestProvide_InjectsConfigSectionsByType(t *testing.T) {
	type inline struct {
		start.Config
		A cCfg
	}
	cases := []struct {
		name    string
		cfg     any
		provide any
		check   func(t *testing.T, boot *start.Bootstrap)
	}{
		{"结构体段，嵌在任意深处", struct {
			start.Config
			Orbit struct{ Data struct{ A cCfg } }
		}{Orbit: struct{ Data struct{ A cCfg } }{struct{ A cCfg }{cCfg{Addr: ":80"}}}},
			cfgConsumer,
			func(t *testing.T, boot *start.Bootstrap) {
				if got := start.Resolve[*cDB](boot).dsn; got != ":80" {
					t.Errorf("配置段 = %q, want :80", got)
				}
			}},
		{"经未导出类型的内嵌结构体", struct{ inline }{inline{A: cCfg{Addr: ":81"}}},
			cfgConsumer,
			func(t *testing.T, boot *start.Bootstrap) {
				if got := start.Resolve[*cDB](boot).dsn; got != ":81" {
					t.Errorf("配置段 = %q, want :81", got)
				}
			}},
		{"非 nil 指针字段", struct {
			start.Config
			A *cCfg
		}{A: &cCfg{Addr: ":82"}},
			cfgConsumer,
			func(t *testing.T, boot *start.Bootstrap) {
				if got := start.Resolve[*cDB](boot).dsn; got != ":82" {
					t.Errorf("配置段 = %q, want :82", got)
				}
			}},
		{"指针参数", struct {
			start.Config
			A *cCfg
		}{A: &cCfg{Addr: ":83"}},
			func(a *cCfg) *cDB { return &cDB{dsn: a.Addr} },
			func(t *testing.T, boot *start.Bootstrap) {
				if got := start.Resolve[*cDB](boot).dsn; got != ":83" {
					t.Errorf("配置段 = %q, want :83", got)
				}
			}},
		{"映射段", struct {
			start.Config
			M map[string]int
		}{M: map[string]int{"a": 1}},
			func(m map[string]int) *cCache { return &cCache{name: fmt.Sprint(m["a"])} },
			func(t *testing.T, boot *start.Bootstrap) {
				if got := start.Resolve[*cCache](boot).name; got != "1" {
					t.Errorf("映射段 = %q, want 1", got)
				}
			}},
		{"切片段", struct {
			start.Config
			S []string
		}{S: []string{"x", "y"}},
			func(s []string) *cCache { return &cCache{name: strings.Join(s, "")} },
			func(t *testing.T, boot *start.Bootstrap) {
				if got := start.Resolve[*cCache](boot).name; got != "xy" {
					t.Errorf("切片段 = %q, want xy", got)
				}
			}},
		{"整份配置本身", cRoot{A: cCfg{Addr: ":84"}},
			func(root cRoot) *cDB { return &cDB{dsn: root.A.Addr} },
			func(t *testing.T, boot *start.Bootstrap) {
				if got := start.Resolve[*cDB](boot).dsn; got != ":84" {
					t.Errorf("整份配置 = %q, want :84", got)
				}
			}},
		{"整份配置以指针传入", &cRoot{A: cCfg{Addr: ":85"}},
			func(root cRoot) *cDB { return &cDB{dsn: root.A.Addr} },
			func(t *testing.T, boot *start.Bootstrap) {
				if got := start.Resolve[*cDB](boot).dsn; got != ":85" {
					t.Errorf("整份配置 = %q, want :85", got)
				}
			}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.check(t, newBoot(t, context.Background(), c.cfg, start.Provide(c.provide)))
		})
	}
}

// 配置段必须恰好一处；结构不对在调用任何 provider 之前报错。
func TestProvide_ConfigSectionMustBeExactlyOne(t *testing.T) {
	const typ = "start_test.cCfg"
	noSection := "start: contrib/start_test.cfgConsumer: parameter 1 (" + typ + "): no provider for it and no section of that type in the config:" +
		" register a provider that returns it, or add a field of that type to the config passed to start.New"
	cases := []struct {
		name string
		cfg  any
		want string
	}{
		{"一处都没有", struct{ start.Config }{}, noSection},
		{"只藏在未导出的具名字段里", struct {
			start.Config
			a cCfg
		}{}, noSection},
		{"指针字段为 nil", struct {
			start.Config
			A *cCfg
		}{}, noSection},
		{"两处", struct {
			start.Config
			A  cCfg
			A2 cCfg
		}{}, "start: contrib/start_test.cfgConsumer: parameter 1 (" + typ + "): config: found 2 sections of type " + typ + " (A, A2); exactly one is allowed"},
		{"只出现在 map 里", struct {
			start.Config
			M map[string]cCfg
		}{}, "start: contrib/start_test.cfgConsumer: parameter 1 (" + typ + "): config: type " + typ + " appears only inside a map or slice (M); declare one field of that type instead"},
		{"只出现在切片里", struct {
			start.Config
			S []cCfg
		}{}, "start: contrib/start_test.cfgConsumer: parameter 1 (" + typ + "): config: type " + typ + " appears only inside a map or slice (S); declare one field of that type instead"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tr := &trace{}
			boot, abort, err := start.New(context.Background(), c.cfg, start.WithWriter(io.Discard), start.Provide(
				func() *cCache { tr.add("cache"); return &cCache{} }, // 排在出错的 provider 前面
				cfgConsumer,
			))
			if err == nil || err.Error() != c.want {
				t.Errorf("New() = %v\nwant %s", err, c.want)
			}
			if boot != nil || abort != nil {
				t.Errorf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
			}
			if got := tr.snapshot(); len(got) != 0 {
				t.Errorf("图有错时不该调用任何 provider，已调用 %v", got)
			}
		})
	}
}

// 标量与接口参数不从配置里取：配置里同类型的字段到处都是，按类型取到的未必是它。
func TestProvide_ScalarsAndInterfacesNeverComeFromConfig(t *testing.T) {
	cfg := struct {
		start.Config
		Name string
		W    io.Writer
	}{Name: "app", W: io.Discard}

	_, _, err := start.New(context.Background(), cfg, start.WithWriter(io.Discard), start.Provide(strConsumer))
	want := "start: contrib/start_test.strConsumer: parameter 1 (string): no provider for it: register a provider that returns it" +
		" (only struct, map, slice, array and pointer types are taken from the config)"
	if err == nil || err.Error() != want {
		t.Errorf("New(string 参数) = %v\nwant %s", err, want)
	}

	_, _, err = start.New(context.Background(), cfg, start.WithWriter(io.Discard), start.Provide(ifaceConsumer))
	want = "start: contrib/start_test.ifaceConsumer: parameter 1 (io.Writer): no provider returns it or a type assignable to it:" +
		" register a provider that returns it, or one that returns its only implementation"
	if err == nil || err.Error() != want {
		t.Errorf("New(接口参数) = %v\nwant %s", err, want)
	}
}

// 接口参数：图里恰好一个 provider 的产出可赋值给它就注入；多个是歧义；精确类型的 provider 优先。
func TestProvide_BindsInterfaceToTheOnlyImplementation(t *testing.T) {
	t.Run("恰好一个实现", func(t *testing.T) {
		boot := newBoot(t, context.Background(), cRoot{}, start.Provide(wantsHandler, newCHandler))
		if _, ok := start.Lookup[*cSvc](boot); !ok {
			t.Fatal("接口参数没有注入")
		}
		if start.Resolve[*cHandler](boot).name != "h1" {
			t.Error("注入的不是图里的那个实现")
		}
	})

	t.Run("精确类型的 provider 优先", func(t *testing.T) {
		boot := newBoot(t, context.Background(), cRoot{}, start.Provide(wantsHandler, newExactHandler, newCHandler))
		if got := start.Resolve[http.Handler](boot).(*cHandler).name; got != "exact" {
			t.Errorf("注入的实现 = %q, want exact", got)
		}
	})

	t.Run("两个实现是歧义", func(t *testing.T) {
		_, _, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard),
			start.Provide(wantsHandler, newCHandler, newCHandler2))
		want := "start: contrib/start_test.wantsHandler: parameter 1 (http.Handler): 2 providers return a type assignable to it" +
			" (contrib/start_test.newCHandler, contrib/start_test.newCHandler2): register one that returns http.Handler itself"
		if err == nil || err.Error() != want {
			t.Errorf("New() = %v\nwant %s", err, want)
		}
	})
}

// 可变参数：图里有产出 []T 的 provider 就注入，没有就传空。
func TestProvide_Variadic(t *testing.T) {
	withOpts := func(db *cDB, opts ...cOpt) *cSvc {
		for _, opt := range opts {
			opt(db)
		}
		return &cSvc{db: db}
	}
	db := func() *cDB { return &cDB{} }

	t.Run("没有 []T 的 provider：传空", func(t *testing.T) {
		boot := newBoot(t, context.Background(), cRoot{}, start.Provide(withOpts, db))
		if got := start.Resolve[*cDB](boot).opts; len(got) != 0 {
			t.Errorf("收到的选项 = %v, want 空", got)
		}
	})

	t.Run("有 []T 的 provider：注入", func(t *testing.T) {
		boot := newBoot(t, context.Background(), cRoot{}, start.Provide(
			withOpts,
			db,
			start.Value([]cOpt{
				func(d *cDB) { d.opts = append(d.opts, "one") },
				func(d *cDB) { d.opts = append(d.opts, "two") },
			}),
		))
		if got := strings.Join(start.Resolve[*cDB](boot).opts, ","); got != "one,two" {
			t.Errorf("收到的选项 = %q, want one,two", got)
		}
	})

	t.Run("只有可变参数", func(t *testing.T) {
		boot := newBoot(t, context.Background(), cRoot{}, start.Provide(
			func(opts ...cOpt) *cCache { return &cCache{name: fmt.Sprint(len(opts))} },
			start.Value([]cOpt{func(*cDB) {}}),
		))
		if got := start.Resolve[*cCache](boot).name; got != "1" {
			t.Errorf("收到的选项个数 = %q, want 1", got)
		}
	})
}

func TestValue(t *testing.T) {
	boot := newBoot(t, context.Background(), cRoot{}, start.Provide(start.Value(42), start.Value("db")))
	if got := start.Resolve[int](boot); got != 42 {
		t.Errorf("Resolve[int] = %d, want 42", got)
	}
	if got := start.Resolve[string](boot); got != "db" {
		t.Errorf("Resolve[string] = %q, want db", got)
	}
}

// ---- 图的校验：全部在调用任何 provider 之前 ----

func TestProvide_RejectsBadShapes(t *testing.T) {
	cases := []struct {
		name string
		fn   any
		want string
	}{
		{"不是函数", 42, "start: Provide: int is not a function"},
		{"类型化的 nil 函数", (func() *cDB)(nil), "start: Provide: function is nil"},
		{"两个产出", func() (*cDB, string) { return nil, "" },
			"start: Provide: contrib/start_test.TestProvide_RejectsBadShapes.func1 has signature func() (*start_test.cDB, string);" +
				" a provider returns P, (P, error), (P, func()), (P, func(), error), nothing or error"},
		{"第二个既不是 error 也不是 func()", func() (*cDB, int) { return nil, 0 },
			"start: Provide: contrib/start_test.TestProvide_RejectsBadShapes.func2 has signature func() (*start_test.cDB, int);" +
				" a provider returns P, (P, error), (P, func()), (P, func(), error), nothing or error"},
		{"三个值顺序不对", func() (*cDB, error, func()) { return nil, nil, nil },
			"start: Provide: contrib/start_test.TestProvide_RejectsBadShapes.func3 has signature func() (*start_test.cDB, error, func());" +
				" a provider returns P, (P, error), (P, func()), (P, func(), error), nothing or error"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			boot, abort, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(c.fn))
			if err == nil || err.Error() != c.want {
				t.Errorf("New() = %v\nwant %s", err, c.want)
			}
			if boot != nil || abort != nil {
				t.Errorf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
			}
		})
	}

	t.Run("nil", func(t *testing.T) {
		_, _, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(nil))
		if err == nil || err.Error() != "start: Provide: provider is nil" {
			t.Errorf("New() = %v, want start: Provide: provider is nil", err)
		}
	})
}

// 一个类型只能有一个 provider；内置对象的类型也不能再被产出。
func TestProvide_RejectsDuplicateTypes(t *testing.T) {
	tr := &trace{}
	boot, abort, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(
		func() *cOther { tr.add("other"); return &cOther{} },
		newCDB, newCDB2,
	))
	want := "start: Provide: *start_test.cDB is provided by both contrib/start_test.newCDB and contrib/start_test.newCDB2:" +
		" register exactly one provider per type"
	if err == nil || err.Error() != want {
		t.Errorf("New() = %v\nwant %s", err, want)
	}
	if boot != nil || abort != nil || len(tr.snapshot()) != 0 {
		t.Errorf("图有错时不该调用任何 provider：%v, cleanup 非 nil = %v, 已调用 %v", boot, abort != nil, tr.snapshot())
	}

	_, _, err = start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(newLogger))
	want = "start: Provide: contrib/start_test.newLogger returns *slog.Logger, which start.New already provides" +
		" (Bootstrap, context, logger, level var, health, emitter and start.Config come from it)"
	if err == nil || err.Error() != want {
		t.Errorf("New() = %v\nwant %s", err, want)
	}
}

func TestProvide_RejectsCycles(t *testing.T) {
	cases := []struct {
		name      string
		providers []any
		want      string
	}{
		{"两个互相依赖", []any{cycA, cycB}, "start: dependency cycle: contrib/start_test.cycA -> contrib/start_test.cycB -> contrib/start_test.cycA"},
		{"自己依赖自己", []any{selfSelf}, "start: dependency cycle: contrib/start_test.selfSelf -> contrib/start_test.selfSelf"},
		{"环只占图的一部分", []any{newCCache, cycB, cycA}, "start: dependency cycle: contrib/start_test.cycB -> contrib/start_test.cycA -> contrib/start_test.cycB"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tr := &trace{}
			providers := append([]any{func() *cOther { tr.add("other"); return &cOther{} }}, c.providers...)
			boot, abort, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(providers...))
			if err == nil || err.Error() != c.want {
				t.Errorf("New() = %v\nwant %s", err, c.want)
			}
			if boot != nil || abort != nil || len(tr.snapshot()) != 0 {
				t.Errorf("图有错时不该调用任何 provider：%v, cleanup 非 nil = %v, 已调用 %v", boot, abort != nil, tr.snapshot())
			}
		})
	}
}

func TestProvide_ReportsMissingDependency(t *testing.T) {
	_, _, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(newCCache, needsMissing))
	want := "start: contrib/start_test.needsMissing: parameter 1 (*start_test.cMissing): no provider for it and no section of that type in the config:" +
		" register a provider that returns it, or add a field of that type to the config passed to start.New"
	if err == nil || err.Error() != want {
		t.Errorf("New() = %v\nwant %s", err, want)
	}
}

// 图里的问题一次报全：缺依赖与重复产出一起列出来。
func TestProvide_ReportsAllGraphErrorsAtOnce(t *testing.T) {
	_, _, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(
		needsMissing, strConsumer, newCDB, newCDB2,
	))
	if err == nil {
		t.Fatal("New() = nil, want 图的错误")
	}
	for _, want := range []string{
		"contrib/start_test.needsMissing: parameter 1 (*start_test.cMissing)",
		"contrib/start_test.strConsumer: parameter 1 (string)",
		"*start_test.cDB is provided by both",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("New() = %v\nwant 含 %q", err, want)
		}
	}
}

// ---- 失败与回滚 ----

// provider 失败：后面的不再调用，已登记的按逆序回滚，日志刷出在最后。
func TestProvide_FailureRollsBack(t *testing.T) {
	tr := &trace{}
	w := &flushWriter{tr: tr}
	boom := errors.New("boom")
	boot, abort, err := start.New(context.Background(), cRoot{}, start.WithWriter(w), start.Provide(
		func(b *start.Bootstrap) (*cDB, error) {
			if err := b.Closer(traceCloser(tr, "c1"), traceCloser(tr, "c2")); err != nil {
				return nil, err
			}
			if err := b.Cleanup(traceCleanup(tr, "a1")); err != nil {
				return nil, err
			}
			return &cDB{}, nil
		},
		func(db *cDB) (*cCache, error) {
			tr.add("cache")
			return nil, boom
		},
		func() *cSvc { tr.add("svc"); return &cSvc{} },
	))
	if err == nil || !strings.HasPrefix(err.Error(), "start: contrib/start_test.TestProvide_FailureRollsBack.func2: boom") || !errors.Is(err, boom) {
		t.Fatalf("New() = %v, want start: <provider>: boom（且 errors.Is 能找到原因）", err)
	}
	if boot != nil || abort != nil {
		t.Fatalf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
	}
	want := []string{"cache", "cleanup:a1", "close:c2", "close:c1", "flush"}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("New 里的回滚 = %v, want %v", got, want)
	}
}

// 回滚自己出的错与原因一起返回。
func TestProvide_RollbackErrorsJoinTheCause(t *testing.T) {
	nope := errors.New("nope")
	boom := errors.New("boom")
	_, _, err := start.New(context.Background(), cRoot{}, start.Provide(
		func(b *start.Bootstrap) (*cDB, error) {
			return &cDB{}, b.Closer(&namedCloser{name: "db", fn: func(context.Context) error { return nope }})
		},
		func(db *cDB) (*cCache, error) { return nil, boom },
	))
	for _, want := range []string{": boom", "start: closer 0 (db): nope"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("New() = %v\nwant 含 %q", err, want)
		}
	}
	if !errors.Is(err, boom) || !errors.Is(err, nope) {
		t.Errorf("New() = %v, want errors.Is 找得到两个错误", err)
	}
}

// provider 里 panic：转成带堆栈的错误，New 不被打崩，同样回滚。
func TestProvide_PanicBecomesError(t *testing.T) {
	tr := &trace{}
	boot, abort, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(
		func(b *start.Bootstrap) (*cDB, error) { return &cDB{}, b.Closer(traceCloser(tr, "pool")) },
		func(db *cDB) *cCache { panic("kaboom") },
	))
	if err == nil || !strings.HasPrefix(err.Error(), "start: contrib/start_test.TestProvide_PanicBecomesError.func2: panicked: kaboom\n") {
		t.Errorf("New() = %q, want 带 provider 名字的 panic 错误", err)
	}
	if !strings.Contains(err.Error(), "goroutine ") {
		t.Errorf("New() = %q, want 带堆栈", err)
	}
	if boot != nil || abort != nil {
		t.Errorf("New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
	}
	if got := tr.snapshot(); !equal(got, []string{"close:pool"}) {
		t.Errorf("回滚 = %v, want [close:pool]", got)
	}
}

// ---- 收尾 ----

// provider 交出的 func() 与它登记的 closer 进同一张表，按登记逆序执行：后构造的先收尾。
func TestProvide_CleanupsRunInReverseOrder(t *testing.T) {
	tr := &trace{}
	boot := newBoot(t, context.Background(), cRoot{}, start.Provide(
		func(b *start.Bootstrap) (*cDB, func(), error) {
			if err := b.Closer(traceCloser(tr, "pool")); err != nil {
				return nil, nil, err
			}
			return &cDB{}, traceCleanup(tr, "db"), nil
		},
		func(db *cDB) (*cCache, func()) { return &cCache{}, traceCleanup(tr, "cache") },
		func(db *cDB, cache *cCache) (*cSvc, func(), error) { return &cSvc{}, traceCleanup(tr, "svc"), nil },
		func() (*cOther, func()) { return &cOther{}, nil }, // nil cleanup 被跳过
	))
	if err := boot.Abort(); err != nil {
		t.Fatalf("Abort() = %v", err)
	}
	want := []string{"cleanup:svc", "cleanup:cache", "cleanup:db", "close:pool"}
	if got := tr.snapshot(); !equal(got, want) {
		t.Errorf("回滚顺序 = %v, want %v", got, want)
	}
}

// provider 出错时它交出的 cleanup 不登记（与 Wire 的约定一致：出错时归 provider 自己管）。
func TestProvide_CleanupIsNotRegisteredOnError(t *testing.T) {
	tr := &trace{}
	_, _, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(
		func() (*cDB, func(), error) { return nil, traceCleanup(tr, "never"), errors.New("boom") },
	))
	if err == nil {
		t.Fatal("New() = nil, want boom")
	}
	if got := tr.snapshot(); len(got) != 0 {
		t.Errorf("出错 provider 的 cleanup 被执行了：%v", got)
	}
}

// ---- 动作函数 ----

// 什么都不返回（或只返回 error）的 provider 只执行、不产出：挂 handler、登记 unit 这类事交给它。
func TestProvide_Invokers(t *testing.T) {
	ctx, cancel := cancellable()
	defer cancel()
	tr := &trace{}
	started := make(chan struct{}, 1)
	boot := newBoot(t, ctx, cRoot{DSN: cDSN{DSN: "main"}}, start.Provide(
		func(db *cDB) { tr.add("after-db:" + db.dsn) },
		func(b *start.Bootstrap) error { return b.Unit("worker", blockingUnit(tr, "worker", started)) },
		func() error { tr.add("action"); return nil },
		func() { tr.add("noop") },
		newCDB,
	))
	// 彼此没有依赖的按登记顺序：三个动作函数先跑，db 之后才是依赖它的那个。
	if got := fmt.Sprint(tr.snapshot()); got != "[action noop after-db:main]" {
		t.Errorf("动作函数的执行 = %s, want [action noop after-db:main]", got)
	}
	if _, ok := start.Lookup[*cDB](boot); !ok {
		t.Error("动作函数依赖的 provider 没有被调用")
	}

	done := runInBackground(boot, orbit.WithSignals())
	waitStarted(t, started)
	cancel()
	if err := waitRun(t, done); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	if got := fmt.Sprint(tr.snapshot()); got != "[action noop after-db:main up:worker down:worker]" {
		t.Errorf("轨迹 = %s", got)
	}
}

func TestProvide_InvokerErrorFailsNew(t *testing.T) {
	boom := errors.New("boom")
	tr := &trace{}
	_, _, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(
		func() *cDB { return &cDB{} },
		func(db *cDB) error { tr.add("action"); return boom },
		func() { tr.add("never") },
	))
	if err == nil || !strings.HasPrefix(err.Error(), "start: contrib/start_test.TestProvide_InvokerErrorFailsNew.func2: boom") || !errors.Is(err, boom) {
		t.Errorf("New() = %v, want 动作函数的错误", err)
	}
	if got := fmt.Sprint(tr.snapshot()); got != "[action]" {
		t.Errorf("调用了 %s, want [action]", got)
	}
}

// ---- 取产物与封口 ----

func TestResolve(t *testing.T) {
	cfg := cRoot{DSN: cDSN{DSN: "main"}}
	boot := newBoot(t, context.Background(), cfg, start.Provide(newCDB))

	db := start.Resolve[*cDB](boot)
	if start.Resolve[*cDB](boot) != db {
		t.Error("Resolve 两次返回的不是同一个产物")
	}
	if start.Resolve[*slog.Logger](boot) != boot.Logger() {
		t.Error("Resolve[*slog.Logger] 与 Logger() 不是同一个")
	}
	if got := start.Resolve[cDSN](boot); got != cfg.DSN {
		t.Errorf("Resolve[cDSN] = %+v, want 配置里的那一段 %+v", got, cfg.DSN)
	}

	if _, ok := start.Lookup[*cCache](boot); ok {
		t.Error("Lookup 没产出的类型 = true")
	}
	if _, ok := start.Lookup[*cDB](nil); ok {
		t.Error("Lookup(nil) = true")
	}
	want := "start: Resolve: nothing provides *start_test.cCache: register a provider that returns it with start.Provide"
	if r := catchPanic(func() { start.Resolve[*cCache](boot) }); r != want {
		t.Errorf("Resolve(没产出) panic = %v\nwant %s", r, want)
	}
}

// New 返回即装配完成：之后的登记一律拒绝，要登记的东西交给 provider。
func TestRegistration_SealedAfterNew(t *testing.T) {
	tr := &trace{}
	boot := newBoot(t, context.Background(), cRoot{})
	sealed := "start: bootstrap is sealed: assembly is complete (start.New has returned): register from a provider"
	for name, attempt := range map[string]func() error{
		"Unit":    func() error { return boot.Unit("w", orbit.UnitFunc(func(context.Context) error { return nil })) },
		"Closer":  func() error { return boot.Closer(traceCloser(tr, "x")) },
		"Cleanup": func() error { return boot.Cleanup(traceCleanup(tr, "x")) },
		"Drain":   func() error { return boot.Drain(traceDrain(tr, "drain")) },
		"Check":   func() error { return boot.Check("x", func(context.Context) error { return nil }) },
	} {
		if err := attempt(); !errors.Is(err, start.ErrSealed) || err.Error() != sealed {
			t.Errorf("New 之后 %s() = %v\nwant %s", name, err, sealed)
		}
	}
	if got := tr.snapshot(); len(got) != 0 {
		t.Errorf("封口后的登记调用不该有副作用，已执行 %v", got)
	}
}

// provider 里调用 Run：装配还没完成，直接拒绝。
func TestRun_RejectedInsideProvider(t *testing.T) {
	var runErr error
	newBoot(t, context.Background(), cRoot{}, start.Provide(
		func(b *start.Bootstrap) *cCache {
			runErr = b.Run()
			return &cCache{}
		},
	))
	if runErr == nil || runErr.Error() != "start: Run called during assembly (inside a provider)" {
		t.Errorf("provider 里的 Run() = %v", runErr)
	}
}

// 报错里的 provider 名字：函数的全限定名只留最后两段路径。
func TestProviderNameInErrors(t *testing.T) {
	_, _, err := start.New(context.Background(), cRoot{}, start.WithWriter(io.Discard), start.Provide(newCCache, newFailingCDB))
	if err == nil || err.Error() != "start: contrib/start_test.newFailingCDB: boom" {
		t.Errorf("New() = %v, want start: contrib/start_test.newFailingCDB: boom", err)
	}
}

func newFailingCDB() (*cDB, error) { return nil, errors.New("boom") }
