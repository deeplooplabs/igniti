package webstarter_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/start"
	"github.com/deeplooplabs/orbit/contrib/web"
	webstarter "github.com/deeplooplabs/orbit/contrib/web/starter"
)

// ---- 测试辅助 ----

// harness 是一个启用了 HTTP starter 的 Bootstrap（Enable 已成功）：run() 才把它交给 Run。
type harness struct {
	t      *testing.T
	cancel context.CancelFunc
	boot   *start.Bootstrap
	srv    *webstarter.Server
	logs   *bytes.Buffer // 装配层日志器的输出：访问日志应该落在这里
	done   <-chan error
	base   string
}

// appConfig 是最小的应用配置：装配层按类型找配置段，start.Config 与 webstarter.Config 各占一个字段。
type appConfig struct {
	start.Config
	HTTP webstarter.Config
}

// newHarness 声明 HTTP starter（带上 opts）并交给 start.New 启用，即手工装配的形态。
func newHarness(t *testing.T, cfg webstarter.Config, startCfg start.Config, opts ...webstarter.Option) *harness {
	t.Helper()
	return newHarnessWith(t, appConfig{Config: startCfg, HTTP: cfg}, start.WithOptions(webstarter.Starter, opts...))
}

// newHarnessWith 自定配置与声明，启用必须成功。
func newHarnessWith(t *testing.T, cfg any, st *start.Starter[webstarter.Config, *webstarter.Server]) *harness {
	t.Helper()
	cancel, boot, logs := newBootWith(t, cfg, st)
	return newHarnessOn(t, cancel, boot, logs, st.Get(boot))
}

// newHarnessOn 把一个启用了 HTTP starter 的 Bootstrap 包成 harness。
func newHarnessOn(t *testing.T, cancel context.CancelFunc, boot *start.Bootstrap, logs *bytes.Buffer, srv *webstarter.Server) *harness {
	t.Helper()
	return &harness{
		t:      t,
		cancel: cancel,
		boot:   boot,
		srv:    srv,
		logs:   logs,
		base:   "http://" + srv.Addr(),
	}
}

// newBootWith 建一个 Bootstrap：配置是 cfg，声明了 declared 里的 starter，装配必须成功。
func newBootWith(t *testing.T, cfg any, declared ...start.Declaration) (context.CancelFunc, *start.Bootstrap, *bytes.Buffer) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	logs := &bytes.Buffer{}
	boot, abort, err := start.New(ctx, cfg, start.WithWriter(logs), start.With(declared...))
	if err != nil {
		t.Fatalf("start.New() = %v", err)
	}
	t.Cleanup(abort)
	return cancel, boot, logs
}

// newBoot 建一个还没启用任何 starter 的 Bootstrap。
func newBoot(t *testing.T) *start.Bootstrap {
	t.Helper()
	_, boot, _ := newBootWith(t, appConfig{})
	return boot
}

// run 在后台把 Bootstrap 交给 Run，并等到探针可访问。
func (h *harness) run() {
	h.t.Helper()
	h.done = h.runOnly()
	h.waitServing()
}

// runOnly 只在后台交给 Run，不等就绪（用于"启动前就出事"的用例）。
func (h *harness) runOnly() <-chan error {
	done := make(chan error, 1)
	go func() { done <- h.boot.Run(orbit.WithSignals()) }()
	return done
}

func (h *harness) waitServing() {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := h.client().Get(h.base + web.LivenessPath)
		if err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.t.Fatalf("HTTP 服务 10s 内没有就绪：%s", h.base)
}

func (h *harness) wait() error {
	h.t.Helper()
	select {
	case err := <-h.done:
		return err
	case <-time.After(10 * time.Second):
		h.t.Fatal("Run() 10s 内没有返回")
		return nil
	}
}

// stop 取消 ctx（优雅关停）并等 Run 返回。
func (h *harness) stop() error {
	h.t.Helper()
	h.cancel()
	return h.wait()
}

func (h *harness) client() *http.Client {
	return &http.Client{Timeout: 5 * time.Second}
}

// get 发 GET，返回响应与响应体。
func (h *harness) get(path string) (*http.Response, string) {
	h.t.Helper()
	resp, err := h.client().Get(h.base + path)
	if err != nil {
		h.t.Fatalf("GET %s: %v", path, err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, string(body)
}

// post 发一个 POST 并返回状态码。请求体超限被拒时服务端可能直接断开连接，此时 ok = false。
func post(url, body string) (status int, ok bool) {
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Post(url, "text/plain", strings.NewReader(body))
	if err != nil {
		return 0, false
	}
	resp.Body.Close()
	return resp.StatusCode, true
}

func loopback() webstarter.Config {
	return webstarter.Config{Addr: "127.0.0.1:0"}
}

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "hello")
	})
}

func assertRefused(t *testing.T, addr string) {
	t.Helper()
	if conn, err := net.DialTimeout("tcp", addr, 2*time.Second); err == nil {
		conn.Close()
		t.Errorf("端口 %s 仍在监听，want 已关闭", addr)
	}
}

// ---- 声明与配置段 ----

func TestStarter_Name(t *testing.T) {
	if got, want := webstarter.Starter.Name(), "web"; got != want {
		t.Errorf("Name() = %q, want %q", got, want)
	}
}

// 配置段按类型找：放在配置的哪一层都行，应用不必指出它在哪。
func TestServer_SectionIsFoundByType(t *testing.T) {
	cfg := struct {
		start.Config
		Orbit struct {
			Server struct {
				HTTP webstarter.Config
			} `yaml:"server"`
		} `yaml:"orbit"`
	}{}
	cfg.Orbit.Server.HTTP = loopback()

	cancel, boot, logs := newBootWith(t, cfg, webstarter.Starter)
	h := newHarnessOn(t, cancel, boot, logs, webstarter.Starter.Get(boot))
	h.run()

	if resp, _ := h.get(web.LivenessPath); resp.StatusCode != http.StatusOK {
		t.Errorf("GET %s = %d, want 200", web.LivenessPath, resp.StatusCode)
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

// 声明了 starter 却没给它留配置段：构造任何东西之前就报错，并说明该怎么加。
func TestServer_SectionIsRequired(t *testing.T) {
	_, _, err := start.New(context.Background(), struct{ start.Config }{}, start.With(webstarter.Starter))
	want := "start: web: config has no section of type webstarter.Config: add a field of that type to the config passed to start.New"
	if err == nil || err.Error() != want {
		t.Errorf("start.New() = %v\nwant %s", err, want)
	}
}

// ---- 默认行为 ----

func TestServer_DefaultChainAndProbes(t *testing.T) {
	h := newHarness(t, loopback(), start.Config{})
	h.srv.Handle("GET /hello", okHandler()) // Build 之后 Run 之前注册业务路由
	units := make(chan string, 8)
	h.boot.Emitter().UnitUpInvoking().Subscribe(func(_ context.Context, ev orbit.UnitUpInvokingEvent) {
		units <- ev.Unit
	})

	h.run()
	if got := h.srv.Addr(); got == "" || strings.HasSuffix(got, ":0") {
		t.Errorf("Addr() = %q, want 实际监听地址", got)
	}

	resp, body := h.get("/hello")
	if resp.StatusCode != http.StatusOK || body != "hello" {
		t.Errorf("GET /hello = %d %q, want 200 hello", resp.StatusCode, body)
	}
	// 默认链装了 request_id：响应头回写。
	if id := resp.Header.Get("X-Request-Id"); len(id) != 32 {
		t.Errorf("X-Request-Id = %q, want 32 位十六进制", id)
	}

	if resp, body = h.get(web.LivenessPath); resp.StatusCode != http.StatusOK {
		t.Errorf("GET %s = %d %q, want 200", web.LivenessPath, resp.StatusCode, body)
	}
	if resp, body = h.get(web.ReadinessPath); resp.StatusCode != http.StatusOK || !strings.Contains(body, `"status":"ok"`) {
		t.Errorf("GET %s = %d %q, want 200 ok", web.ReadinessPath, resp.StatusCode, body)
	}

	// 默认链装了 access_log：用的是装配层的日志器，带 request_id。
	if logs := h.logs.String(); !strings.Contains(logs, "web: request") || !strings.Contains(logs, "path=/hello") || !strings.Contains(logs, "request_id=") {
		t.Errorf("访问日志 = %q, want 含 web: request、path 与 request_id", logs)
	}

	// 登记的 unit 名字是 http。
	select {
	case unit := <-units:
		if unit != "http" {
			t.Errorf("unit 名字 = %q, want http", unit)
		}
	default:
		t.Error("没有经 Emitter 收到 unit.up_invoking")
	}

	if err := h.stop(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	assertRefused(t, h.srv.Addr())
}

func TestServer_ReadinessReportsChecks(t *testing.T) {
	h := newHarness(t, loopback(), start.Config{})
	if err := h.boot.Check("db", func(context.Context) error { return errors.New("db down") }); err != nil {
		t.Fatalf("Check() = %v", err)
	}
	h.run()

	resp, body := h.get(web.ReadinessPath)
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(body, `"db":"db down"`) {
		t.Errorf("GET %s = %d %q, want 503 且逐项列出检查结果", web.ReadinessPath, resp.StatusCode, body)
	}
	// 存活探针不受业务检查影响。
	if resp, _ := h.get(web.LivenessPath); resp.StatusCode != http.StatusOK {
		t.Errorf("GET %s = %d, want 200", web.LivenessPath, resp.StatusCode)
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

func TestServer_ReadinessUsesCheckTimeout(t *testing.T) {
	startCfg := start.Config{Health: start.HealthConfig{CheckTimeout: 30 * time.Millisecond}}
	h := newHarness(t, loopback(), startCfg)
	if err := h.boot.Check("slow", func(ctx context.Context) error {
		select {
		case <-time.After(5 * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}); err != nil {
		t.Fatalf("Check() = %v", err)
	}
	h.run()

	begin := time.Now()
	resp, body := h.get(web.ReadinessPath)
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(body, "context deadline exceeded") {
		t.Errorf("GET %s = %d %q, want 503 且检查项按 orbit.health.check_timeout 超时", web.ReadinessPath, resp.StatusCode, body)
	}
	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Errorf("探针耗时 %s, want 远小于默认的 2s 预算", elapsed)
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

func TestServer_WithHandler(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle("GET /orders", okHandler())
	h := newHarness(t, loopback(), start.Config{}, webstarter.WithHandler(mux))
	h.run()

	if resp, body := h.get("/orders"); resp.StatusCode != http.StatusOK || body != "hello" {
		t.Errorf("GET /orders = %d %q, want 200 hello", resp.StatusCode, body)
	}
	if resp, _ := h.get(web.ReadinessPath); resp.StatusCode != http.StatusOK {
		t.Errorf("GET %s = %d, want 200（WithHandler 不挤掉探针）", web.ReadinessPath, resp.StatusCode)
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

// ---- 中间件链 ----

func TestServer_ExplicitMiddlewares(t *testing.T) {
	type probe func(t *testing.T, h *harness)
	cases := []struct {
		name          string
		mws           []webstarter.Middleware
		pattern       string
		handler       http.Handler
		check         probe
		wantAccessLog bool
	}{
		{
			name:    "显式空链是一个都不装",
			mws:     []webstarter.Middleware{},
			pattern: "GET /hello",
			handler: okHandler(),
			check: func(t *testing.T, h *harness) {
				resp, _ := h.get("/hello")
				if id := resp.Header.Get("X-Request-Id"); id != "" {
					t.Errorf("空链下仍有 X-Request-Id = %q", id)
				}
			},
		},
		{
			name:    "只装 recover 时 panic 转成 500",
			mws:     []webstarter.Middleware{{Recover: true}},
			pattern: "GET /boom",
			handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("bang") }),
			check: func(t *testing.T, h *harness) {
				resp, body := h.get("/boom")
				if resp.StatusCode != http.StatusInternalServerError || !strings.Contains(body, `"status":500`) {
					t.Errorf("GET /boom = %d %q, want 500 Problem", resp.StatusCode, body)
				}
				if id := resp.Header.Get("X-Request-Id"); id != "" {
					t.Errorf("没有装 request_id 却有 X-Request-Id = %q", id)
				}
				if logs := h.logs.String(); !strings.Contains(logs, "web: panic recovered") {
					t.Errorf("recover 的日志 = %q, want 含 web: panic recovered", logs)
				}
			},
		},
		{
			name:    "max_body 限制请求体",
			mws:     []webstarter.Middleware{{RequestID: true}, {MaxBody: &webstarter.MaxBodyConfig{Limit: 64}}},
			pattern: "POST /echo",
			handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, err := io.ReadAll(r.Body)
				var maxErr *http.MaxBytesError
				if errors.As(err, &maxErr) {
					w.WriteHeader(http.StatusRequestEntityTooLarge)
				}
			}),
			check: func(t *testing.T, h *harness) {
				if status, ok := post(h.base+"/echo", "hi"); !ok || status != http.StatusOK {
					t.Errorf("64 字节以内 = %d (ok=%v), want 200", status, ok)
				}
				if status, ok := post(h.base+"/echo", strings.Repeat("x", 200)); ok && status != http.StatusRequestEntityTooLarge {
					t.Errorf("超过 64 字节 = %d, want 413", status)
				}
			},
		},
		{
			name:    "timeout 给请求设时限",
			mws:     []webstarter.Middleware{{Timeout: &webstarter.TimeoutConfig{Duration: 30 * time.Millisecond}}},
			pattern: "GET /slow",
			handler: http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }),
			check: func(t *testing.T, h *harness) {
				resp, body := h.get("/slow")
				if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(body, `"status":503`) {
					t.Errorf("GET /slow = %d %q, want 503 Problem", resp.StatusCode, body)
				}
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := loopback()
			cfg.Middlewares = c.mws
			h := newHarness(t, cfg, start.Config{})
			h.srv.Handle(c.pattern, c.handler)
			h.run()
			c.check(t, h)

			// access_log 只有显式列出（或走默认链）才装。
			if got := strings.Contains(h.logs.String(), "web: request"); got != c.wantAccessLog {
				t.Errorf("有访问日志 = %v, want %v", got, c.wantAccessLog)
			}
			if err := h.stop(); err != nil {
				t.Fatalf("Run() = %v", err)
			}
		})
	}
}

// ---- 失败路径 ----

func TestServer_InvalidConfig(t *testing.T) {
	const oneField = "start: web: webstarter: middlewares[0]: exactly one field must be set (request_id, access_log, recover, max_body, timeout)"
	cases := []struct {
		name string
		cfg  webstarter.Config
		want string
	}{
		{"空项", webstarter.Config{Middlewares: []webstarter.Middleware{{}}}, oneField},
		{"一项填两个字段", webstarter.Config{Middlewares: []webstarter.Middleware{{RequestID: true, AccessLog: true}}}, oneField},
		{"max_body 上限为零", webstarter.Config{Middlewares: []webstarter.Middleware{{RequestID: true}, {MaxBody: &webstarter.MaxBodyConfig{}}}}, "start: web: webstarter: middlewares[1]: max_body: limit must be positive, got 0"},
		{"max_body 上限为负", webstarter.Config{Middlewares: []webstarter.Middleware{{MaxBody: &webstarter.MaxBodyConfig{Limit: -1}}}}, "start: web: webstarter: middlewares[0]: max_body: limit must be positive, got -1"},
		{"timeout 时限为零", webstarter.Config{Middlewares: []webstarter.Middleware{{Timeout: &webstarter.TimeoutConfig{}}}}, "start: web: webstarter: middlewares[0]: timeout: duration must be positive, got 0s"},
		{"read_header_timeout 为负", webstarter.Config{ReadHeaderTimeout: -time.Second}, "start: web: webstarter: read_header_timeout must not be negative, got -1s"},
		{"read_timeout 为负", webstarter.Config{ReadTimeout: -time.Second}, "start: web: webstarter: read_timeout must not be negative, got -1s"},
		{"write_timeout 为负", webstarter.Config{WriteTimeout: -time.Second}, "start: web: webstarter: write_timeout must not be negative, got -1s"},
		{"idle_timeout 为负", webstarter.Config{IdleTimeout: -time.Second}, "start: web: webstarter: idle_timeout must not be negative, got -1s"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// 经 start.With 声明：New 直接报错，不返回 Bootstrap。
			_, _, err := start.New(context.Background(), appConfig{HTTP: c.cfg}, start.With(webstarter.Starter))
			if err == nil || err.Error() != c.want {
				t.Fatalf("start.New() = %v\nwant %s", err, c.want)
			}

			// 经 Enable：失败即封口，Bootstrap 之后的启用都带着同一个原因。
			_, boot, _ := newBootWith(t, appConfig{HTTP: c.cfg})
			if _, err := webstarter.Starter.Enable(boot); err == nil || err.Error() != c.want {
				t.Fatalf("Enable() = %v\nwant %s", err, c.want)
			}
			_, err = webstarter.Starter.Enable(boot)
			if !errors.Is(err, start.ErrSealed) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("封口后 Enable() = %v, want 包裹 ErrSealed 与原因 %s", err, c.want)
			}
		})
	}
}

func TestServer_PortConflictFailsFast(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen() = %v", err)
	}
	defer ln.Close()

	cfg := webstarter.Config{Addr: ln.Addr().String()}
	want := "start: web: webstarter: listen " + ln.Addr().String() + ": "

	// 经 start.With 声明：New 直接报错。
	_, _, err = start.New(context.Background(), appConfig{HTTP: cfg}, start.With(webstarter.Starter))
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("start.New() = %v\nwant 前缀 %q", err, want)
	}

	// 经 Enable：失败即封口，Run 把同一个原因原样报回来，不会把服务拉起来。
	_, boot, _ := newBootWith(t, appConfig{HTTP: cfg})
	_, err = webstarter.Starter.Enable(boot)
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("Enable() = %v\nwant 前缀 %q", err, want)
	}
	if runErr := boot.Run(orbit.WithSignals()); runErr == nil || runErr.Error() != err.Error() {
		t.Errorf("Run() = %v, want 与 Enable 相同的原因 %v", runErr, err)
	}
}

func TestServer_DefaultAddr(t *testing.T) {
	// 默认端口被别的进程占着时这个用例无从验证。
	probe, err := net.Listen("tcp", webstarter.DefaultAddr)
	if err != nil {
		t.Skipf("%s 被占用，跳过：%v", webstarter.DefaultAddr, err)
	}
	probe.Close()

	_, boot, _ := newBootWith(t, appConfig{HTTP: webstarter.Config{}}, webstarter.Starter)
	if got := webstarter.Starter.Get(boot).Addr(); got != webstarter.DefaultAddr {
		t.Errorf("addr 留空时 Addr() = %q, want %q", got, webstarter.DefaultAddr)
	}
}

func TestServer_AbortClosesListener(t *testing.T) {
	h := newHarness(t, loopback(), start.Config{})
	addr := h.srv.Addr()
	if err := h.boot.Abort(); err != nil {
		t.Fatalf("Abort() = %v", err)
	}
	assertRefused(t, addr)
}

func TestServer_CancelledBeforeRunClosesListener(t *testing.T) {
	// 启动前 ctx 就取消了：orbit.Run 直接早退，监听器由 Bootstrap 的收尾补关。
	h := newHarness(t, loopback(), start.Config{})
	addr := h.srv.Addr()
	h.cancel()
	h.done = h.runOnly()
	if err := h.wait(); !errors.Is(err, context.Canceled) {
		t.Errorf("Run() = %v, want context.Canceled", err)
	}
	assertRefused(t, addr)
}

// ---- Wire provider ----

func TestProvide(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle("GET /orders", okHandler())
	cancel, boot, logs := newBootWith(t, appConfig{HTTP: loopback()})
	srv, err := webstarter.Provide(boot, mux)
	if err != nil {
		t.Fatalf("Provide() = %v", err)
	}
	h := newHarnessOn(t, cancel, boot, logs, srv)
	h.run()

	// 与声明时带 WithHandler 等价：业务 handler 挂在 /，探针仍在。
	if resp, body := h.get("/orders"); resp.StatusCode != http.StatusOK || body != "hello" {
		t.Errorf("GET /orders = %d %q, want 200 hello", resp.StatusCode, body)
	}
	if resp, _ := h.get(web.ReadinessPath); resp.StatusCode != http.StatusOK {
		t.Errorf("GET %s = %d, want 200", web.ReadinessPath, resp.StatusCode)
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

// Provide 产出的就是 starter 的产物：Get 取到的是同一个。
func TestProvide_GetReturnsTheSameServer(t *testing.T) {
	_, boot, _ := newBootWith(t, appConfig{HTTP: loopback()})
	srv, err := webstarter.Provide(boot, http.NotFoundHandler())
	if err != nil {
		t.Fatalf("Provide() = %v", err)
	}
	if got := webstarter.Starter.Get(boot); got != srv {
		t.Errorf("Get(boot) = %p, want Provide 产出的 %p", got, srv)
	}
}

// 定制只在第一次启用时生效：声明在 start.With 里的 starter 再经 Provide 带定制启用会报错，
// 而不是悄悄丢掉 handler。
func TestProvide_AfterDeclarationConflicts(t *testing.T) {
	_, boot, _ := newBootWith(t, appConfig{HTTP: loopback()}, webstarter.Starter)
	_, err := webstarter.Provide(boot, http.NotFoundHandler())
	want := "start: web: already enabled; pass its options where it is first enabled"
	if err == nil || err.Error() != want {
		t.Errorf("Provide() = %v\nwant %s", err, want)
	}
}

func TestProvide_OnSealedBootstrap(t *testing.T) {
	boot := newBoot(t)
	if err := boot.Abort(); err != nil {
		t.Fatalf("Abort() = %v", err)
	}
	srv, err := webstarter.Provide(boot, http.NotFoundHandler())
	if srv != nil {
		t.Errorf("Provide() = %v, want nil", srv)
	}
	if !errors.Is(err, start.ErrSealed) || err.Error() != "start: bootstrap is sealed: aborted" {
		t.Errorf("Provide() = %v, want start: bootstrap is sealed: aborted", err)
	}
}
