// 命令 web 演示一个标准 igniti HTTP 微服务：
// 配置加载 → 提前监听 → contrib/web 中间件链（请求 ID / 访问日志 / panic 恢复 / 请求体上限 / 请求超时）
// 与 JSON、Problem 响应 → 健康探针 → contrib/builtin/log 日志接线 → 独立运维端口 → 摘流传播窗口 → 优雅关停 → 被动资源 LIFO 关闭。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/builtin/debug"
	ignitihttp "github.com/deeplooplabs/igniti/contrib/builtin/http"
	ignitilog "github.com/deeplooplabs/igniti/contrib/builtin/log"
	"github.com/deeplooplabs/igniti/contrib/config"
	"github.com/deeplooplabs/igniti/contrib/web"
)

// Config 是可热改配置（端口等静态项改了也不生效，需重启进程）。
// 优先级：代码默认值 < 指定 yaml 文件 < 环境变量。
type Config struct {
	HTTPAddr     string        `yaml:"http_addr" env:"EX_HTTP_ADDR"`
	OpsAddr      string        `yaml:"ops_addr" env:"EX_OPS_ADDR"`
	DrainTimeout time.Duration `yaml:"drain_timeout" env:"EX_DRAIN_TIMEOUT"`
	Greeting     string        `yaml:"greeting" env:"EX_GREETING"`
}

// echoRequest 是 POST /echo 的请求体；web.Decode 严格解码，未知字段直接 400。
type echoRequest struct {
	Name string `json:"name"`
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

func subscribeLifecycleLogs(em *igniti.Emitter, logger *slog.Logger) {
	log := func(ctx context.Context, kind, unit string, err error) {
		logger.DebugContext(ctx, "lifecycle", "kind", kind, "unit", unit, "err", err)
	}
	em.AppStarting().Subscribe(func(ctx context.Context, _ igniti.AppStartingEvent) {
		log(ctx, em.AppStarting().Kind(), "", nil)
	})
	em.UnitUpInvoking().Subscribe(func(ctx context.Context, ev igniti.UnitUpInvokingEvent) {
		log(ctx, em.UnitUpInvoking().Kind(), ev.Unit, nil)
	})
	em.AppDraining().Subscribe(func(ctx context.Context, _ igniti.AppDrainingEvent) {
		log(ctx, em.AppDraining().Kind(), "", nil)
	})
	em.AppStopping().Subscribe(func(ctx context.Context, _ igniti.AppStoppingEvent) {
		log(ctx, em.AppStopping().Kind(), "", nil)
	})
	em.UnitDownInvoking().Subscribe(func(ctx context.Context, ev igniti.UnitDownInvokingEvent) {
		log(ctx, em.UnitDownInvoking().Kind(), ev.Unit, nil)
	})
	em.UnitDownInvoked().Subscribe(func(ctx context.Context, ev igniti.UnitDownInvokedEvent) {
		log(ctx, em.UnitDownInvoked().Kind(), ev.Unit, ev.Err)
	})
	em.AppClosing().Subscribe(func(ctx context.Context, _ igniti.AppClosingEvent) {
		log(ctx, em.AppClosing().Kind(), "", nil)
	})
	em.AppStopped().Subscribe(func(ctx context.Context, ev igniti.AppStoppedEvent) {
		log(ctx, em.AppStopped().Kind(), "", ev.Err)
	})
}

func main() {
	defaults := Config{
		HTTPAddr:     "127.0.0.1:18080",
		OpsAddr:      "127.0.0.1:19091",
		DrainTimeout: 2 * time.Second,
		Greeting:     "hello from igniti",
	}
	// CONFIG_FILE 显式指定路径；未设置时 WithFile("") 跳过文件，框架绝不自动搜当前目录，也不解析 os.Args。
	cfg, err := config.Load(defaults, config.WithFile(os.Getenv("CONFIG_FILE")))
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(1)
	}

	// 日志接线用 contrib/builtin/log：JSON handler，LevelVar 显式接线（同时传给 contrib/builtin/debug，
	// 运维端点改级别直接作用到业务 logger）；flush 交给 run 注册为 Closer，在关停末尾刷出。
	lv := new(slog.LevelVar)
	lv.Set(slog.LevelInfo)
	h, flush, err := ignitilog.NewHandler(ignitilog.StdlibJSON, ignitilog.Config{LevelVar: lv, Writer: os.Stderr})
	if err != nil {
		fmt.Fprintln(os.Stderr, "build logger:", err)
		os.Exit(1)
	}
	logger := slog.New(ignitilog.NewAttrsHandler(h))

	if err := run(context.Background(), cfg, logger, lv, flush, nil); err != nil {
		logger.Error("exited with error", "err", err)
		os.Exit(1)
	}
}

// run 完成同步装配并调用 igniti.Run。flush 是日志刷出句柄（注册为 Closer；测试传 nil）。
// onReady 在监听器就绪后立刻回调实际地址（测试传 nil 以外的回调以使用 ":0" 端口）。
// extraOpts 追加在内建选项之后（后写覆盖先写）：测试传 igniti.WithSignals() 关闭内建信号处理。
func run(ctx context.Context, cfg Config, logger *slog.Logger, lv *slog.LevelVar, flush ignitilog.Flushable, onReady func(httpAddr, opsAddr string), extraOpts ...igniti.Option) error {
	// 1) 提前 net.Listen：端口冲突当场同步报错，ln.Addr() 立即可知（无需 Ready 探针或轮询猜端口）。
	httpLn, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen http %s: %w", cfg.HTTPAddr, err)
	}
	// igniti.Run 接管后 Down 会关闭监听器，这里的 defer 只兜底 igniti.Run 之前/之中的提前返回，重复 Close 忽略错误即可。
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
	h := igniti.NewHealth()
	if err := h.Register("store", st.Ping); err != nil {
		return err
	}

	// 2) 业务端口：只暴露业务接口与探针，绝不暴露 http.DefaultServeMux（import pprof 会往它上面注册路由）。
	mux := http.NewServeMux()
	// 探针统一挂载：GET /healthz/live 与 GET /healthz/ready（路径与之前手工注册一致）。
	web.MountHealth(mux, h)
	mux.Handle("GET /hello", web.Handle(func(w http.ResponseWriter, r *http.Request) error {
		// request-scoped 数据走 r.Context()（如 trace/日志），应用级依赖（store/cfg）走闭包捕获；
		// 请求 ID 由 web.RequestID 中间件注入 ctx 并回写响应头 X-Request-Id。
		logger.InfoContext(r.Context(), "serving /hello", "request_id", web.RequestIDFromContext(r.Context()))
		return web.JSON(w, http.StatusOK, map[string]string{"message": cfg.Greeting})
	}))
	mux.Handle("POST /echo", web.Handle(func(w http.ResponseWriter, r *http.Request) error {
		var req echoRequest
		// web.Decode 严格解码 JSON 请求体：未知字段 / 多个 JSON 值 / 空请求体 → 400 Problem；
		// 请求体超过 MaxBody 上限 → 413。解码失败直接返回，由 web.Handle 映射为 Problem 响应。
		if err := web.Decode(r, &req); err != nil {
			return err
		}
		return web.JSON(w, http.StatusOK, map[string]string{"message": cfg.Greeting + ", " + req.Name})
	}))
	// Chain 第一个参数是最外层、最先执行；流式/SSE 路由不要套 Timeout（本示例没有此类路由）。
	handler := web.Chain(mux,
		web.RequestID(),
		web.AccessLog(logger),
		web.Recover(logger),
		web.MaxBody(1<<20),
		web.Timeout(10*time.Second),
	)

	// 3) 独立运维端口：version / loglevel / pprof 与业务流量隔离；传给 http.Unit 的 Handler 是内部独立 mux。
	// 运维端口不套 web.Timeout（pprof 的 trace 是流式响应，Timeout 会缓冲整个响应），也不套业务中间件链。
	opsMux := debug.New(debug.WithVersion(version), debug.WithLevelVar(lv))

	// web.NewServer 返回带安全默认值的 *http.Server，装配期校验选项（如负数超时直接报错）。
	httpSrv, err := web.NewServer(handler, web.WithReadHeaderTimeout(5*time.Second))
	if err != nil {
		return fmt.Errorf("build http server: %w", err)
	}
	opsSrv, err := web.NewServer(opsMux, web.WithReadHeaderTimeout(5*time.Second))
	if err != nil {
		return fmt.Errorf("build ops server: %w", err)
	}

	units := []igniti.Unit{
		igniti.Named("http", ignitihttp.New(httpSrv, httpLn)),
		igniti.Named("ops", ignitihttp.New(opsSrv, opsLn)),
	}

	// 摘流动作：注销注册中心/LB（drain 函数与传播窗口并行，优雅关停和自然完成都会执行；异常失败跳过）。
	deregister := func(dctx context.Context) error {
		logger.InfoContext(dctx, "drain: deregistered from discovery (simulated)")
		return nil
	}

	// 被动资源（WithClosers 按 LIFO、注册逆序关闭）：先注册日志刷出，再注册 store，
	// 关停时因此 store 先关、日志刷出最后执行——store 的 Close 会写日志，刷出必须在其之后，
	// 换成带缓冲的日志 Writer（如 *bufio.Writer）时也不会丢掉最后那批日志。
	var closers []igniti.Closer
	if flush != nil {
		closers = append(closers, ignitilog.Closer{F: flush})
	}
	closers = append(closers, st)

	logger.Info("starting", "http", httpLn.Addr().String(), "ops", opsLn.Addr().String())
	em := igniti.NewEmitter()
	subscribeLifecycleLogs(em, logger)
	opts := []igniti.Option{
		igniti.WithLogger(logger),
		igniti.WithHealth(h), // 框架自动流转：启动→Running（ready 200），停机→Draining（ready 立即 503）
		igniti.WithDrain(deregister),
		igniti.WithDrainTimeout(cfg.DrainTimeout), // LB/调用方缓存传播窗口，让摘流先生效再断流量
		// closers 在关资源阶段（所有 Unit 停止后）才按逆序关闭，
		// 保证 HTTP 停机预算内处理在途请求时 store 仍然可用、日志最后刷出！
		igniti.WithClosers(closers...),
		igniti.WithEmitter(em),
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM), // 显式声明监听信号；WithSignals() 空参则关闭信号处理
	}
	opts = append(opts, extraOpts...)
	return igniti.Run(ctx, units, opts...)
}
