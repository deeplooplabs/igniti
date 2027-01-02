package webstart_test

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
	webstart "github.com/deeplooplabs/orbit/contrib/web/start"
)

// ---- 测试辅助 ----

// harness 是一个装配了 HTTP 服务的 Bootstrap：run() 才把它交给 Run。
type harness struct {
	t      *testing.T
	cancel context.CancelFunc
	boot   *start.Bootstrap
	srv    *webstart.Server
	logs   *bytes.Buffer // 装配层日志器的输出：访问日志应该落在这里
	done   <-chan error
	base   string
}

// appConfig 是最小的应用配置：装配层按类型找配置段，start.Config 与 webstart.Config 各占一个字段。
type appConfig struct {
	start.Config
	HTTP webstart.Config
}

// manualServer 是手工挂路由的形态：不要根 handler，路由挂在 Server 的路由器上
// （Build 之后、Run 之前注册）。
func manualServer(cfg webstart.Config, b *start.Bootstrap) (*webstart.Server, error) {
	return webstart.New(cfg, b, nil)
}

// newHarness 装配手工挂路由的 HTTP 服务（配置是 cfg 与 startCfg），extra 里的 provider 一并登记
// （Check / Drain 之类的登记经 provider 做：New 返回后 Bootstrap 已封口）。
func newHarness(t *testing.T, cfg webstart.Config, startCfg start.Config, extra ...any) *harness {
	t.Helper()
	return newHarnessWith(t, appConfig{Config: startCfg, HTTP: cfg}, append([]any{manualServer}, extra...)...)
}

// newHarnessWith 自定配置与 provider 列表，装配必须成功。
func newHarnessWith(t *testing.T, cfg any, providers ...any) *harness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	logs := &bytes.Buffer{}
	boot, abort, err := start.New(ctx, cfg, start.WithWriter(logs), start.Provide(providers...))
	if err != nil {
		t.Fatalf("start.New() = %v", err)
	}
	t.Cleanup(abort)
	srv := start.Resolve[*webstart.Server](boot)
	return &harness{
		t:      t,
		cancel: cancel,
		boot:   boot,
		srv:    srv,
		logs:   logs,
		base:   "http://" + srv.Addr(),
	}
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

func loopback() webstart.Config {
	return webstart.Config{Addr: "127.0.0.1:0"}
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

// ---- 配置段 ----

// 配置段按类型找：放在配置的哪一层都行，应用不必指出它在哪。
func TestServer_SectionIsFoundByType(t *testing.T) {
	cfg := struct {
		start.Config
		Orbit struct {
			Server struct {
				HTTP webstart.Config
			} `yaml:"server"`
		} `yaml:"orbit"`
	}{}
	cfg.Orbit.Server.HTTP = loopback()

	h := newHarnessWith(t, cfg, manualServer)
	h.run()

	resp, _ := h.get(web.LivenessPath)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET %s = %d, want 200", web.LivenessPath, resp.StatusCode)
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

// 登记了 starter 却没给它留配置段：构造任何东西之前就报错，并说明该怎么加。
func TestServer_SectionIsRequired(t *testing.T) {
	_, _, err := start.New(context.Background(), struct{ start.Config }{},
		start.Provide(webstart.New, start.Value(http.NotFoundHandler())))
	want := "start: web/start.New: parameter 1 (webstart.Config): no provider for it and no section of that type in the config:" +
		" register a provider that returns it, or add a field of that type to the config passed to start.New"
	if err == nil || err.Error() != want {
		t.Errorf("start.New() = %v\nwant %s", err, want)
	}
}

// 根 handler 是一个普通的 http.Handler 参数：业务构造函数产出什么 mux，它就挂什么。
func TestServer_RootHandlerFromAProvider(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle("GET /orders", okHandler())
	h := newHarnessWith(t, appConfig{HTTP: loopback()},
		start.Value[http.Handler](mux),
		webstart.New,
	)
	h.run()

	resp, body := h.get("/orders")
	if resp.StatusCode != http.StatusOK || body != "hello" {
		t.Errorf("GET /orders = %d %q, want 200 hello", resp.StatusCode, body)
	}
	resp, _ = h.get(web.ReadinessPath)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET %s = %d, want 200（根 handler 不挤掉探针）", web.ReadinessPath, resp.StatusCode)
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run() = %v", err)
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

	resp, body = h.get(web.LivenessPath)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET %s = %d %q, want 200", web.LivenessPath, resp.StatusCode, body)
	}
	resp, body = h.get(web.ReadinessPath)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, `"status":"ok"`) {
		t.Errorf("GET %s = %d %q, want 200 ok", web.ReadinessPath, resp.StatusCode, body)
	}

	// 默认链装了 access_log：用的是装配层的日志器，带 request_id。
	logs := h.logs.String()
	if !strings.Contains(logs, "web: request") || !strings.Contains(logs, "path=/hello") || !strings.Contains(logs, "request_id=") {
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
	h := newHarness(t, loopback(), start.Config{},
		func(b *start.Bootstrap) error {
			return b.Check("db", func(context.Context) error { return errors.New("db down") })
		})
	h.run()

	resp, body := h.get(web.ReadinessPath)
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(body, `"db":"db down"`) {
		t.Errorf("GET %s = %d %q, want 503 且逐项列出检查结果", web.ReadinessPath, resp.StatusCode, body)
	}
	// 存活探针不受业务检查影响。
	resp, _ = h.get(web.LivenessPath)
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET %s = %d, want 200", web.LivenessPath, resp.StatusCode)
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}

func TestServer_ReadinessUsesCheckTimeout(t *testing.T) {
	startCfg := start.Config{Health: start.HealthConfig{CheckTimeout: 30 * time.Millisecond}}
	h := newHarness(t, loopback(), startCfg,
		func(b *start.Bootstrap) error {
			return b.Check("slow", func(ctx context.Context) error {
				select {
				case <-time.After(5 * time.Second):
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		})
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

// ---- 中间件链 ----

func TestServer_ExplicitMiddlewares(t *testing.T) {
	type probe func(t *testing.T, h *harness)
	cases := []struct {
		name          string
		mws           []webstart.Middleware
		pattern       string
		handler       http.Handler
		check         probe
		wantAccessLog bool
	}{
		{
			name:    "显式空链是一个都不装",
			mws:     []webstart.Middleware{},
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
			mws:     []webstart.Middleware{{Recover: true}},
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
			mws:     []webstart.Middleware{{RequestID: true}, {MaxBody: &webstart.MaxBodyConfig{Limit: 64}}},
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
			mws:     []webstart.Middleware{{Timeout: &webstart.TimeoutConfig{Duration: 30 * time.Millisecond}}},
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
	const oneField = "start: web/start_test.manualServer: webstart: middlewares[0]: exactly one field must be set (request_id, access_log, recover, max_body, timeout)"
	cases := []struct {
		name string
		cfg  webstart.Config
		want string
	}{
		{"空项", webstart.Config{Middlewares: []webstart.Middleware{{}}}, oneField},
		{"一项填两个字段", webstart.Config{Middlewares: []webstart.Middleware{{RequestID: true, AccessLog: true}}}, oneField},
		{"max_body 上限为零", webstart.Config{Middlewares: []webstart.Middleware{{RequestID: true}, {MaxBody: &webstart.MaxBodyConfig{}}}}, "start: web/start_test.manualServer: webstart: middlewares[1]: max_body: limit must be positive, got 0"},
		{"max_body 上限为负", webstart.Config{Middlewares: []webstart.Middleware{{MaxBody: &webstart.MaxBodyConfig{Limit: -1}}}}, "start: web/start_test.manualServer: webstart: middlewares[0]: max_body: limit must be positive, got -1"},
		{"timeout 时限为零", webstart.Config{Middlewares: []webstart.Middleware{{Timeout: &webstart.TimeoutConfig{}}}}, "start: web/start_test.manualServer: webstart: middlewares[0]: timeout: duration must be positive, got 0s"},
		{"read_header_timeout 为负", webstart.Config{ReadHeaderTimeout: -time.Second}, "start: web/start_test.manualServer: webstart: read_header_timeout must not be negative, got -1s"},
		{"read_timeout 为负", webstart.Config{ReadTimeout: -time.Second}, "start: web/start_test.manualServer: webstart: read_timeout must not be negative, got -1s"},
		{"write_timeout 为负", webstart.Config{WriteTimeout: -time.Second}, "start: web/start_test.manualServer: webstart: write_timeout must not be negative, got -1s"},
		{"idle_timeout 为负", webstart.Config{IdleTimeout: -time.Second}, "start: web/start_test.manualServer: webstart: idle_timeout must not be negative, got -1s"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// New 直接报错，不返回 Bootstrap。
			boot, abort, err := start.New(context.Background(), appConfig{HTTP: c.cfg}, start.WithWriter(io.Discard), start.Provide(manualServer))
			if err == nil || err.Error() != c.want {
				t.Fatalf("start.New() = %v\nwant %s", err, c.want)
			}
			if boot != nil || abort != nil {
				t.Errorf("start.New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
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

	cfg := webstart.Config{Addr: ln.Addr().String()}
	want := "start: web/start_test.manualServer: webstart: listen " + ln.Addr().String() + ": "

	// New 直接报错，不返回 Bootstrap：端口被占不会拖到 Run。
	boot, abort, err := start.New(context.Background(), appConfig{HTTP: cfg}, start.WithWriter(io.Discard), start.Provide(manualServer))
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("start.New() = %v\nwant 前缀 %q", err, want)
	}
	if boot != nil || abort != nil {
		t.Errorf("start.New() = %v, cleanup 非 nil = %v, want nil, nil", boot, abort != nil)
	}
}

func TestServer_DefaultAddr(t *testing.T) {
	// 默认端口被别的进程占着时这个用例无从验证。
	probe, err := net.Listen("tcp", webstart.DefaultAddr)
	if err != nil {
		t.Skipf("%s 被占用，跳过：%v", webstart.DefaultAddr, err)
	}
	probe.Close()

	h := newHarnessWith(t, appConfig{HTTP: webstart.Config{}}, manualServer)
	if got := h.srv.Addr(); got != webstart.DefaultAddr {
		t.Errorf("addr 留空时 Addr() = %q, want %q", got, webstart.DefaultAddr)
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
