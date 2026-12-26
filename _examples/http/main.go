// 命令 http 演示一个标准 ignite HTTP 微服务：
// 配置加载 → 提前监听 → 健康探针 → 独立运维端口 → 摘流传播窗口 → 优雅关停 → 被动资源 LIFO 关闭。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/deeplooplabs/ignite"
	"github.com/deeplooplabs/ignite/contrib/basics/debug"
	"github.com/deeplooplabs/ignite/contrib/basics/health"
	ignitehttp "github.com/deeplooplabs/ignite/contrib/basics/http"
	"github.com/deeplooplabs/ignite/contrib/config"
)

// Config 是可热改配置（端口等静态项改了也不生效，需重启进程）。
// 优先级：代码默认值 < 指定 yaml 文件 < 环境变量。
type Config struct {
	HTTPAddr     string        `yaml:"http_addr" env:"EX_HTTP_ADDR"`
	OpsAddr      string        `yaml:"ops_addr" env:"EX_OPS_ADDR"`
	DrainTimeout time.Duration `yaml:"drain_timeout" env:"EX_DRAIN_TIMEOUT"`
	Greeting     string        `yaml:"greeting" env:"EX_GREETING"`
}

const version = "1.0.0"

// store 模拟一个外部依赖（如 *sql.DB 连接池）：实现 Ping 供健康检查，实现 Close(ctx) 供 Closer 关闭。
type store struct {
	logger *slog.Logger
	closed atomic.Bool
}

func (s *store) Ping(ctx context.Context) error {
	if s.closed.Load() {
		return errors.New("store is closed")
	}
	return nil
}

func (s *store) Close(ctx context.Context) error {
	s.closed.Store(true)
	s.logger.InfoContext(ctx, "store closed (after all units stopped)")
	return nil
}

func main() {
	defaults := Config{
		HTTPAddr:     "127.0.0.1:18080",
		OpsAddr:      "127.0.0.1:19091",
		DrainTimeout: 2 * time.Second,
		Greeting:     "hello from ignite",
	}
	// CONFIG_FILE 显式指定路径；未设置时 WithFile("") 跳过文件，框架绝不自动搜当前目录，也不解析 os.Args。
	cfg, err := config.Load(defaults, config.WithFile(os.Getenv("CONFIG_FILE")))
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(1)
	}

	// LevelVar 显式接线：同时传给 slog.HandlerOptions 与 contrib/basics/debug，运维端点改级别直接作用到业务 logger。
	lv := new(slog.LevelVar)
	lv.Set(slog.LevelInfo)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lv}))

	if err := run(context.Background(), cfg, logger, lv, nil); err != nil {
		logger.Error("exited with error", "err", err)
		os.Exit(1)
	}
}

// run 完成同步装配并调用 ignite.Run。onReady 在监听器就绪后立刻回调实际地址（测试传 nil 以外的回调以使用 ":0" 端口）。
// extraOpts 追加在内建选项之后（后写覆盖先写）：测试传 ignite.WithSignals() 关闭内建信号处理。
func run(ctx context.Context, cfg Config, logger *slog.Logger, lv *slog.LevelVar, onReady func(httpAddr, opsAddr string), extraOpts ...ignite.Option) error {
	// 1) 提前 net.Listen：端口冲突当场同步报错，ln.Addr() 立即可知（无需 Ready 探针或轮询猜端口）。
	httpLn, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen http %s: %w", cfg.HTTPAddr, err)
	}
	// Run 接管后 Shutdown 会关闭监听器，这里的 defer 只兜底 Run 之前/之中的提前返回，重复 Close 忽略错误即可。
	defer func() { _ = httpLn.Close() }()

	opsLn, err := net.Listen("tcp", cfg.OpsAddr)
	if err != nil {
		return fmt.Errorf("listen ops %s: %w", cfg.OpsAddr, err)
	}
	defer func() { _ = opsLn.Close() }()

	if onReady != nil {
		onReady(httpLn.Addr().String(), opsLn.Addr().String())
	}

	st := &store{logger: logger}
	h := ignite.NewHealth()
	if err := h.Add("store", st.Ping); err != nil {
		return err
	}

	// 2) 业务端口：只暴露业务接口与探针，绝不暴露 http.DefaultServeMux（import pprof 会往它上面注册路由）。
	ready, err := health.ReadinessHandler(h) // 默认选项下不可能失败；装配期报错
	if err != nil {
		return fmt.Errorf("build readiness handler: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /healthz/live", health.LivenessHandler(h))
	mux.Handle("GET /healthz/ready", ready)
	mux.Handle("GET /hello", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// request-scoped 数据走 r.Context()（如 trace/日志），应用级依赖（store/cfg）走闭包捕获。
		logger.InfoContext(r.Context(), "serving /hello")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"message": cfg.Greeting})
	}))

	// 3) 独立运维端口：version / loglevel / pprof 与业务流量隔离；传给 http.Unit 的 Handler 是内部独立 mux。
	opsMux := debug.New(debug.WithVersion(version), debug.WithLevelVar(lv))

	units := []ignite.Unit{
		ignite.Named("http", ignitehttp.New(&http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}, httpLn)),
		ignite.Named("ops", ignitehttp.New(&http.Server{Handler: opsMux, ReadHeaderTimeout: 5 * time.Second}, opsLn)),
	}

	// 摘流动作：注销注册中心/LB（drain 函数与传播窗口并行，优雅关停和自然完成都会执行；异常失败跳过）。
	deregister := func(dctx context.Context) error {
		logger.InfoContext(dctx, "drain: deregistered from discovery (simulated)")
		return nil
	}

	logger.Info("starting", "http", httpLn.Addr().String(), "ops", opsLn.Addr().String())
	opts := []ignite.Option{
		ignite.WithLogger(logger),
		ignite.WithHealth(h), // 框架自动流转：启动→Running（ready 200），停机→Draining（ready 立即 503）
		ignite.WithDrain(deregister),
		ignite.WithDrainTimeout(cfg.DrainTimeout), // LB/调用方缓存传播窗口，让摘流先生效再断流量
		// store 注册为 Closer：在关资源阶段（所有 Unit 停止后）才关闭，
		// 保证 HTTP 停机预算内处理在途请求时 store 仍然可用！
		ignite.WithClosers(st),
		ignite.WithEvents(func(ev ignite.Event) {
			if ev.Kind != ignite.EventUnitExit {
				logger.Debug("lifecycle", "kind", ev.Kind, "unit", ev.Unit, "err", ev.Err)
			}
		}),
		ignite.WithSignals(os.Interrupt, syscall.SIGTERM), // 显式声明监听信号；WithSignals() 空参则关闭信号处理
	}
	opts = append(opts, extraOpts...)
	return ignite.Run(ctx, units, opts...)
}
