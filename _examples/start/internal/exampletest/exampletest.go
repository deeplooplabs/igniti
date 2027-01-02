// Package exampletest 是示例的测试辅助，只被 _test.go 文件 import。
//
// 端到端场景在这里写成可复用的函数，装配点（main 的 run）与用到它的组件测试跑同一份：
// 组件自己被怎么构造，与装配层实际构造它的方式，行为始终一致。
package exampletest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/_examples/start/internal/appconfig"
	"github.com/deeplooplabs/orbit/_examples/start/internal/kv"
	"github.com/deeplooplabs/orbit/_examples/start/internal/kvdriver"
	sqlstart "github.com/deeplooplabs/orbit/contrib/sql/start"
	"github.com/deeplooplabs/orbit/contrib/start"
)

// Run 是装配点的形状：main.go 的 run 是它，别的装配形态也可以拿同一组场景跑。
type Run func(ctx context.Context, cfg appconfig.Config, opts ...orbit.Option) error

// App 是一次示例运行对外可见的部分：两个端口的地址与两个库的 DSN。
type App struct {
	HTTP       string // http://127.0.0.1:<port>，业务端口
	Ops        string // http://127.0.0.1:<port>，运维端口
	MainDSN    string
	ArchiveDSN string
}

// apps 给每次 New 一个独占的编号：库按 DSN 隔离，两个测试不会看到彼此的数据。
var apps atomic.Int64

// New 造一份测试用的配置：默认配置，换成两个空闲端口与本测试独占的两个库。
// 返回调用方要交给 Run 的配置，以及之后发请求、核对数据要用的地址。
func New(t testing.TB) (appconfig.Config, App) {
	t.Helper()
	n := apps.Add(1)
	app := App{
		HTTP:       "http://" + freeAddr(t),
		Ops:        "http://" + freeAddr(t),
		MainDSN:    fmt.Sprintf("start-example-test-%d-main", n),
		ArchiveDSN: fmt.Sprintf("start-example-test-%d-archive", n),
	}
	t.Cleanup(func() {
		kvdriver.Reset(app.MainDSN)
		kvdriver.Reset(app.ArchiveDSN)
	})

	cfg := appconfig.Default()
	cfg.Orbit.Server.HTTP.Addr = strings.TrimPrefix(app.HTTP, "http://")
	cfg.Orbit.Ops.Addr = strings.TrimPrefix(app.Ops, "http://")
	cfg.Orbit.Data.Database = sqlstart.Config{
		kv.Main:    {Driver: kvdriver.Name, DSN: app.MainDSN},
		kv.Archive: {Driver: kvdriver.Name, DSN: app.ArchiveDSN},
	}
	return cfg, app
}

// ServesEndToEnd 是主场景：装配点把 starter 与业务组件接起来之后走一遍全部接口，
// 再优雅关停，核对收尾顺序。
func ServesEndToEnd(t testing.TB, run Run) {
	t.Helper()
	cfg, app := New(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, orbit.WithSignals()) }() // 测试进程里关闭信号监听
	var stop sync.Once                                         // 测试体与 t.Cleanup 都可能来停，只能停一次
	t.Cleanup(func() { stop.Do(func() { cancel(); <-done }) })

	app.WaitReady(t)
	app.Exercise(t)

	// 优雅关停：先停 unit（两个 HTTP 服务），再按登记的逆序收尾；run 返回 nil。
	var err error
	stop.Do(func() { cancel(); err = <-done })
	if err != nil {
		t.Fatalf("run returned %v after its context was cancelled, want nil", err)
	}
	app.AssertStopped(t)
	// Store.Close 要写主库：使用统计落盘了，说明业务组件的收尾跑在连接池关闭之前。
	app.AssertUsage(t, kv.Usage{Gets: 3, Misses: 1, Puts: 1})
}

// FailsFastWhenTheHTTPPortIsTaken：业务端口被占时 start.New 当场失败（不带病启动），
// 在它之前建好的资源——运维端口的监听——已经被 New 回滚。
func FailsFastWhenTheHTTPPortIsTaken(t testing.TB, run Run) {
	t.Helper()
	cfg, app := New(t)
	ln, err := net.Listen("tcp", cfg.Orbit.Server.HTTP.Addr)
	if err != nil {
		t.Fatalf("occupy the HTTP port: %v", err)
	}
	defer ln.Close()

	err = run(context.Background(), cfg, orbit.WithSignals())
	if err == nil || !strings.Contains(err.Error(), "start: web/start.New: webstart:") || !strings.Contains(err.Error(), "listen") {
		t.Fatalf("run error = %v, want the web starter's listen failure", err)
	}
	app.AssertFree(t, "ops")
}

// FailsWhenADatabaseIsNotConfigured：业务组件按名字取库，名字没有配置就在装配期报错。
// 失败发生之前 starter 已经启用、建了资源（运维端口的监听），回滚要把它们都关掉；业务端口此时
// 还没监听——它的 provider 在 kv.New 之后（根 handler 要 kv 的产物）。
func FailsWhenADatabaseIsNotConfigured(t testing.TB, run Run) {
	t.Helper()
	cfg, app := New(t)
	delete(cfg.Orbit.Data.Database, kv.Archive)

	err := run(context.Background(), cfg, orbit.WithSignals())
	want := `sqlstart: database "archive" is not configured (configured: main)`
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("run error = %v, want it to contain %q", err, want)
	}
	app.AssertStopped(t)
}

// Ready 是就绪探针的响应体。
type Ready struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks"`
}

// WaitReady 等到就绪探针变 200，并核对检查项：每个库一项，由 sql starter 登记，全部通过。
func (a App) WaitReady(t testing.TB) {
	t.Helper()
	WaitFor(t, 10*time.Second, "readiness to pass", func() bool {
		return Get(t, a.HTTP+"/healthz/ready", nil) == http.StatusOK
	})
	var ready Ready
	if code := Get(t, a.HTTP+"/healthz/ready", &ready); code != http.StatusOK {
		t.Fatalf("readiness went from 200 back to %d", code)
	}
	want := map[string]string{"db.main": "ok", "db.archive": "ok"}
	if ready.Status != "ok" || len(ready.Checks) != len(want) {
		t.Fatalf("readiness = %+v, want status ok with the checks %v", ready, want)
	}
	for name, status := range want {
		if ready.Checks[name] != status {
			t.Errorf("readiness check %q = %q, want %q", name, ready.Checks[name], status)
		}
	}
}

// Exercise 走一遍示例的接口：业务路由（含归档库兜底与错误响应）和运维端点。
// 它发出的调用同时决定了使用统计的数字，ServesEndToEnd 按这里发的调用核对（3 次 Get、1 次未命中、1 次 Put）。
func (a App) Exercise(t testing.TB) {
	t.Helper()

	var hello struct {
		Message string `json:"message"`
	}
	if code := Get(t, a.HTTP+"/hello", &hello); code != http.StatusOK || hello.Message != "hello, orbit" {
		t.Errorf("GET /hello = %d %+v, want 200 with the configured greeting", code, hello)
	}

	type entry struct {
		Key    string `json:"key"`
		Value  string `json:"value"`
		Source string `json:"source"`
	}
	// 归档库里预先放一个键（绕过接口直接写库）：主库没有的键由归档库兜底，响应里说明来源。
	Seed(t, a.ArchiveDSN, "legacy", "from archive")
	var legacy entry
	if code := Get(t, a.HTTP+"/kv/legacy", &legacy); code != http.StatusOK || legacy != (entry{"legacy", "from archive", kv.Archive}) {
		t.Errorf("GET /kv/legacy = %d %+v, want 200 with the value from archive", code, legacy)
	}

	if code := Put(t, a.HTTP+"/kv/greeting", `{"value":"hi"}`); code != http.StatusNoContent {
		t.Errorf("PUT /kv/greeting = %d, want 204", code)
	}
	var stored entry
	if code := Get(t, a.HTTP+"/kv/greeting", &stored); code != http.StatusOK || stored != (entry{"greeting", "hi", kv.Main}) {
		t.Errorf("GET /kv/greeting = %d %+v, want 200 with the stored value from main", code, stored)
	}

	// 错误响应都是 Problem JSON。
	if code, ct := Do(t, http.MethodGet, a.HTTP+"/kv/no-such-key", "", nil); code != http.StatusNotFound || !strings.HasPrefix(ct, "application/problem+json") {
		t.Errorf("GET a missing key = %d %q, want 404 application/problem+json", code, ct)
	}
	for name, body := range map[string]string{
		"not JSON":      `{value:`,
		"empty body":    ``,
		"empty value":   `{"value":""}`,
		"unknown field": `{"value":"x","extra":1}`,
	} {
		if code := Put(t, a.HTTP+"/kv/greeting", body); code != http.StatusBadRequest {
			t.Errorf("PUT with %s = %d, want 400", name, code)
		}
	}

	// 运维端口：与业务流量隔离，/loglevel 改的是应用日志的级别。
	if code := Get(t, a.Ops+"/version", nil); code != http.StatusOK {
		t.Errorf("GET ops /version = %d, want 200", code)
	}
	var level struct {
		Level string `json:"level"`
	}
	if code, _ := Do(t, http.MethodPut, a.Ops+"/loglevel?level=debug", "", &level); code != http.StatusOK || level.Level != "debug" {
		t.Errorf("PUT ops /loglevel = %d %+v, want 200 debug", code, level)
	}
	if code := Get(t, a.Ops+"/loglevel", &level); code != http.StatusOK || level.Level != "debug" {
		t.Errorf("GET ops /loglevel = %d %+v, want 200 debug", code, level)
	}
	if code, _ := Do(t, http.MethodPut, a.Ops+"/loglevel?level=info", "", nil); code != http.StatusOK {
		t.Errorf("PUT ops /loglevel back to info = %d, want 200", code)
	}
}

// AssertStopped 断言两个端口都已经不再服务：run 返回时监听已经关了。
func (a App) AssertStopped(t testing.TB) {
	t.Helper()
	a.AssertFree(t, "http", "ops")
}

// AssertFree 断言几个端口（"http" / "ops"）此刻可以重新监听——之前占着它们的监听已经关了。
func (a App) AssertFree(t testing.TB, ports ...string) {
	t.Helper()
	for _, name := range ports {
		addr := map[string]string{"http": a.HTTP, "ops": a.Ops}[name]
		if addr == "" {
			t.Fatalf("unknown port %q", name)
		}
		ln, err := net.Listen("tcp", strings.TrimPrefix(addr, "http://"))
		if err != nil {
			t.Errorf("the %s port is still held: %v", name, err)
			continue
		}
		ln.Close()
	}
}

// AssertUsage 断言关停时写进主库的使用统计。一行都没有，说明 Store.Close 没有执行、
// 或者执行时主库连接池已经关了——两者都是收尾顺序错了。
func (a App) AssertUsage(t testing.TB, want kv.Usage) {
	t.Helper()
	raw, ok := Read(t, a.MainDSN, kv.StatsKey)
	if !ok {
		t.Fatalf("usage stats were not written to the main database: Store.Close did not run before the pool was closed")
	}
	var got kv.Usage
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("usage stats %q: %v", raw, err)
	}
	if got != want {
		t.Errorf("usage stats = %+v, want %+v", got, want)
	}
}

var counters atomic.Int64

// Seed 直接往一个库里写一个键（绕过接口）。dsn 必须是本测试独占的。
func Seed(t testing.TB, dsn, key, value string) {
	t.Helper()
	db := open(t, dsn)
	defer db.Close()
	if _, err := db.Exec(kvdriver.PutSQL, key, value); err != nil {
		t.Fatalf("seed %s: %v", dsn, err)
	}
}

// Read 直接从一个库里读一个键；键不存在时返回 ("", false)。
func Read(t testing.TB, dsn, key string) (string, bool) {
	t.Helper()
	db := open(t, dsn)
	defer db.Close()
	var value string
	err := db.QueryRow(kvdriver.GetSQL, key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", false
	}
	if err != nil {
		t.Fatalf("read %s: %v", dsn, err)
	}
	return value, true
}

// DSNs 是一组测试库的 DSN。
type DSNs struct{ Main, Archive string }

// NewStore 经真实的装配层与 sql starter 造一个 Store：两个库的 DSN 本测试独占。
// 返回的 abort 关掉连接池（Bootstrap 的回滚）；测试结束时也会自动调一次，重复调用是 no-op。
func NewStore(t testing.TB) (*kv.Store, DSNs, func()) {
	t.Helper()
	_, app := New(t)
	// 装配层按类型在配置里找配置段：测试里用一个只有两段的最小配置。
	cfg := struct {
		start.Config
		Databases sqlstart.Config
	}{
		Databases: sqlstart.Config{
			kv.Main:    {Driver: kvdriver.Name, DSN: app.MainDSN},
			kv.Archive: {Driver: kvdriver.Name, DSN: app.ArchiveDSN},
		},
	}
	boot, abort, err := start.New(context.Background(), cfg, start.WithWriter(io.Discard), start.Provide(sqlstart.New))
	if err != nil {
		t.Fatalf("start.New: %v", err)
	}
	t.Cleanup(abort)
	store, _, err := kv.New(start.Resolve[*sqlstart.Databases](boot), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("kv.New: %v", err)
	}
	return store, DSNs{Main: app.MainDSN, Archive: app.ArchiveDSN}, abort
}

func open(t testing.TB, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open(kvdriver.Name, dsn)
	if err != nil {
		t.Fatalf("open %s: %v", dsn, err)
	}
	return db
}

// Get 发 GET，Put 发带 JSON 请求体的 PUT；out 不为 nil 时把响应解码进去。
// 连接失败（服务还没起或已经停了）时返回 0。
func Get(t testing.TB, url string, out any) int {
	t.Helper()
	code, _ := Do(t, http.MethodGet, url, "", out)
	return code
}

func Put(t testing.TB, url, body string) int {
	t.Helper()
	code, _ := Do(t, http.MethodPut, url, body, nil)
	return code
}

// Do 发一个请求，返回状态码与 Content-Type；连接失败时返回 (0, "")。
func Do(t testing.TB, method, url, body string, out any) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new %s request to %s: %v", method, url, err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	client := http.Client{Timeout: 5 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return 0, ""
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("%s %s: read body: %v", method, url, err)
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("%s %s: decode %q: %v", method, url, raw, err)
		}
	}
	return res.StatusCode, res.Header.Get("Content-Type")
}

// WaitFor 轮询直到 cond 为真；超时则让测试失败，并在报错里说明在等什么。
func WaitFor(t testing.TB, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// WriteConfig 把一段 YAML 写进临时文件，返回路径。
func WriteConfig(t testing.TB, yaml string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), fmt.Sprintf("config-%d.yaml", counters.Add(1)))
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

// freeAddr 挑一个当前空闲的回环地址（127.0.0.1:<port>）交给示例去监听。
func freeAddr(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on an ephemeral port: %v", err)
	}
	defer ln.Close()
	return "127.0.0.1:" + strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
}
