package ops_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/_examples/start/internal/exampletest"
	"github.com/deeplooplabs/orbit/_examples/start/internal/ops"
	"github.com/deeplooplabs/orbit/contrib/start"
)

// appConfig 是最小的应用配置：装配层按类型找配置段，start.Config 与 ops.Config 各占一个字段。
type appConfig struct {
	start.Config
	Ops ops.Config
}

// newBoot 建一个 Bootstrap：配置是 cfg，带上 opts，装配必须成功。
func newBoot(t *testing.T, ctx context.Context, cfg appConfig, opts ...start.Option) (*start.Bootstrap, func()) {
	t.Helper()
	boot, abort, err := start.New(ctx, cfg, append([]start.Option{start.WithWriter(io.Discard)}, opts...)...)
	if err != nil {
		t.Fatalf("start.New: %v", err)
	}
	t.Cleanup(abort)
	return boot, abort
}

func TestStarter_Name(t *testing.T) {
	if got, want := ops.Starter.Name(), "ops"; got != want {
		t.Errorf("Name() = %q, want %q", got, want)
	}
}

// 声明之后由装配层构造：Build 里监听并把关闭登记进 Bootstrap，回滚之后监听就关了。
func TestServer_BuildListensAndRollsBack(t *testing.T) {
	boot, abort := newBoot(t, context.Background(), appConfig{Ops: ops.Config{Addr: "127.0.0.1:0"}}, start.With(ops.Starter))
	srv := ops.Starter.Get(boot)
	if srv.Addr() == "" || srv.Addr() == "127.0.0.1:0" {
		t.Fatalf("Addr = %q after Build, want the actual port", srv.Addr())
	}

	abort()
	ln, err := net.Listen("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("the listener is still held after the rollback: %v", err)
	}
	ln.Close()
}

// addr 留空取默认地址。默认值只绑回环——运维端口不对外暴露。
func TestServer_AddrDefaultsToLoopback(t *testing.T) {
	host, _, err := net.SplitHostPort(ops.DefaultAddr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		t.Errorf("DefaultAddr = %q, want a loopback address", ops.DefaultAddr)
	}

	// 默认端口被别的进程占着时这个用例无从验证。
	probe, err := net.Listen("tcp", ops.DefaultAddr)
	if err != nil {
		t.Skipf("%s 被占用，跳过：%v", ops.DefaultAddr, err)
	}
	probe.Close()

	boot, _ := newBoot(t, context.Background(), appConfig{Ops: ops.Config{}}, start.With(ops.Starter))
	if got := ops.Starter.Get(boot).Addr(); got != ops.DefaultAddr {
		t.Errorf("addr 留空时 Addr() = %q, want %q", got, ops.DefaultAddr)
	}
}

// 端口被占：Build 当场报错，错误带 starter 的名字。
func TestServer_BuildFailsWhenPortIsTaken(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	boot, _ := newBoot(t, context.Background(), appConfig{Ops: ops.Config{Addr: ln.Addr().String()}})
	_, err = ops.Starter.Enable(boot)
	if err == nil || !strings.Contains(err.Error(), "start: ops: ops: listen ") {
		t.Fatalf("Enable error = %v, want the listen failure attributed to the ops starter", err)
	}
}

// 运维端点由 Run 期间的真实服务提供；/loglevel 改的是装配层的 LevelVar——也就是应用日志自己的级别。
func TestServer_ServesDebugEndpoints(t *testing.T) {
	// Run 用的是 New 收到的 ctx：取消它就是优雅关停。
	ctx, cancel := context.WithCancel(context.Background())
	boot, _ := newBoot(t, ctx, appConfig{Ops: ops.Config{Addr: "127.0.0.1:0"}}, start.With(ops.Starter))
	base := "http://" + ops.Starter.Get(boot).Addr()
	lv := boot.LevelVar()

	done := make(chan error, 1)
	go func() { done <- boot.Run(orbit.WithSignals()) }() // 测试进程里关闭信号监听
	var stop sync.Once                                    // 测试体与 t.Cleanup 都可能来停，只能停一次
	t.Cleanup(func() { stop.Do(func() { cancel(); <-done }) })

	var level struct {
		Level string `json:"level"`
	}
	exampletest.WaitFor(t, 5*time.Second, "the ops port to answer", func() bool {
		return exampletest.Get(t, base+"/loglevel", &level) == http.StatusOK
	})
	if level.Level != "info" {
		t.Errorf("initial level = %q, want info", level.Level)
	}
	if code, _ := exampletest.Do(t, http.MethodPut, base+"/loglevel?level=debug", "", &level); code != http.StatusOK || level.Level != "debug" || lv.Level() != slog.LevelDebug {
		t.Errorf("PUT /loglevel = %d %+v, level var = %v; want 200, debug, Debug", code, level, lv.Level())
	}
	if code, _ := exampletest.Do(t, http.MethodPut, base+"/loglevel?level=verbose", "", nil); code != http.StatusBadRequest || lv.Level() != slog.LevelDebug {
		t.Errorf("PUT an unknown level = %d, level var = %v; want 400 and no change", code, lv.Level())
	}
	for _, path := range []string{"/version", "/debug/pprof/"} {
		if code := exampletest.Get(t, base+path, nil); code != http.StatusOK {
			t.Errorf("GET ops %s = %d, want 200", path, code)
		}
	}

	// 优雅关停：unit 停了，登记的 closer 关掉监听，Run 返回 nil。
	var runErr error
	stop.Do(func() { cancel(); runErr = <-done })
	if runErr != nil {
		t.Fatalf("Run returned %v after its context was cancelled, want nil", runErr)
	}
	if code := exampletest.Get(t, base+"/version", nil); code != 0 {
		t.Errorf("the ops port still answered %d after Run returned", code)
	}
}
