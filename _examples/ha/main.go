// 命令 ha 演示高可用常见组合：服务注册 + 摘流注销 + Leader 选举单活任务。
// 单进程内起两个互相独立的 ignite.Run 模拟两个节点，观察节点 1 优雅下线后节点 2 接管、全程无双跑。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/deeplooplabs/ignite"
	"github.com/deeplooplabs/ignite/contrib/cluster"
	"github.com/deeplooplabs/ignite/contrib/registry"
	"github.com/deeplooplabs/ignite/contrib/schedule"
)

type NodeConfig struct {
	ID           string        // 实例唯一 ID（注册中心 Instance.ID）
	ServiceName  string        // 注册的服务名（调用方按服务名发现实例）
	ElectionName string        // 选主键：同一 ElectionName 的节点竞争同一个领导者租约
	Addr         string        // 实例服务地址（host:port），登记到注册中心供他人发现
	LeaseTTL     time.Duration // 租约 TTL（默认 6s）
	RenewEvery   time.Duration // 续约/心跳间隔（默认 LeaseTTL/3）
	DrainTimeout time.Duration // 注销后给调用方服务发现缓存传播的时间窗口（默认 300ms）
	TaskInterval time.Duration // leader 单活后台任务执行间隔（默认 500ms）
}

type NodeDeps struct {
	Registry registry.Backend // 注册中心后端：演示用 registry.Memory；生产换成 etcd/Consul 等实现
	Elector  cluster.Elector  // 选举后端：演示用 cluster.MemoryElector；生产换成 Redis/etcd 等实现
	Logger   *slog.Logger
	// OnTerm 在每次任期函数开始与结束时回调（可选观测钩子，测试用来精确断言任期区间不重叠）。
	OnTerm func(nodeID string, start bool)
}

// runNode 启动并管理一个独立节点的完整生命周期（一次独立的 ignite.Run）。
// 真实跨进程部署时每个 OS 进程调用一次 runNode；本示例为了用内存后端演示选主切换，在同一进程起两个。
func runNode(ctx context.Context, cfg NodeConfig, deps NodeDeps, extraOpts ...ignite.Option) error {
	if deps.Logger == nil {
		deps.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 6 * time.Second
	}
	if cfg.RenewEvery <= 0 {
		cfg.RenewEvery = cfg.LeaseTTL / 3
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 300 * time.Millisecond
	}
	if cfg.TaskInterval <= 0 {
		cfg.TaskInterval = 500 * time.Millisecond
	}

	// 1) 服务注册：Registrar 本身是 Unit（负责 Register + 周期 Heartbeat）。
	inst := registry.Instance{ID: cfg.ID, Name: cfg.ServiceName, Addr: cfg.Addr}
	reg, err := registry.NewRegistrar(deps.Registry, inst,
		registry.WithHeartbeatInterval(cfg.RenewEvery),
		registry.WithLogger(deps.Logger),
	)
	if err != nil {
		return err
	}

	// 2) 单活任期函数：只有抢到租约的节点才会执行；租约丢失或停机时 termCtx 被取消。
	term := func(termCtx context.Context) error {
		if deps.OnTerm != nil {
			deps.OnTerm(cfg.ID, true)
			defer deps.OnTerm(cfg.ID, false)
		}
		deps.Logger.Info("elected leader: term started", "node", cfg.ID)
		defer deps.Logger.Info("term exited completely", "node", cfg.ID)

		// 关键：每次任期都在函数体内【新建】Scheduler，绝不跨任期复用实例！
		// 且把任期 termCtx 直接交给 Scheduler.Run：租约丢失/停机 → termCtx 取消 → 任务 ctx 立即取消并等在途收尾。
		leaderSched, err := schedule.New(schedule.WithLogger(deps.Logger), schedule.WithInflightTimeout(2*time.Second))
		if err != nil {
			return err
		}
		if _, err := leaderSched.Every(cfg.TaskInterval, func(jctx context.Context) error {
			deps.Logger.Info("leader-only job executing", "leader", cfg.ID)
			return nil
		}, schedule.Named("leader-only-job"), schedule.WithImmediate()); err != nil {
			return err
		}
		// Scheduler 本身就是 Unit 语义的 Run：阻塞到 termCtx 取消并完成在途 drain 后返回 nil，天然符合 TermFunc 契约。
		// 这里不再嵌套调用 ignite.Run，避免在任期内部再开一套信号监听与预算状态机。
		return leaderSched.Run(termCtx)
	}

	leader, err := cluster.NewSingleton(cfg.ElectionName, deps.Elector, term,
		cluster.WithLeaseTTL(cfg.LeaseTTL),
		cluster.WithRenewInterval(cfg.RenewEvery),
		cluster.WithLogger(deps.Logger),
	)
	if err != nil {
		return err
	}

	units := []ignite.Unit{
		ignite.Named("registrar", reg),
		ignite.Named("singleton", leader),
	}

	// WithDrain(reg.Deregister)：停机第 2 阶段先把实例从注册中心注销（同时立刻停止心跳续期，防止刚注销又被心跳刷活），
	// 再配合 WithDrainTimeout 给上游调用方的服务发现缓存留出传播时间；此时 worker / 任务还在跑，服务还没断！
	// 第 3 阶段才停止 Singleton 和 Registrar（Shutdown 内部也会调幂等的 Deregister，不会重复报错）。
	opts := []ignite.Option{
		ignite.WithLogger(deps.Logger),
		ignite.WithDrain(reg.Deregister),
		ignite.WithDrainTimeout(cfg.DrainTimeout),
		ignite.WithShutdownTimeout(10 * time.Second),
		// 内嵌/多实例共进程时关闭内建信号，让信号统一由最外层 main 管；单进程独立部署时可改为 WithSignals(SIGINT, SIGTERM)。
		ignite.WithSignals(),
	}
	opts = append(opts, extraOpts...)
	return ignite.Run(ctx, units, opts...)
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	// main 统一接管一次 OS 信号：提前 Ctrl+C 会立即取消父 ctx，演示流程立刻转入优雅退出。
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	// 内存后端只在同一进程内共享状态（本示例两个节点在同一个进程所以能互通）；
	// 生产多进程部署把这两行换成实现相同接口的分布式后端即可，runNode 代码无需任何改动。
	backend := registry.NewMemory()
	elector, err := cluster.NewMemoryElector()
	if err != nil {
		logger.Error("create memory elector failed", "err", err)
		os.Exit(1)
	}

	// 跟踪当前在任 leader（只有一个任期在跑，OnTerm 与任期起止同步调用）。
	var leaderMu sync.Mutex
	curLeader := ""
	setLeader := func(id string) {
		leaderMu.Lock()
		curLeader = id
		leaderMu.Unlock()
	}
	getLeader := func() string {
		leaderMu.Lock()
		defer leaderMu.Unlock()
		return curLeader
	}

	deps := NodeDeps{
		Registry: backend,
		Elector:  elector,
		Logger:   logger,
		OnTerm: func(nodeID string, start bool) {
			if start {
				setLeader(nodeID)
			} else {
				setLeader("")
			}
		},
	}
	cfgA := NodeConfig{ID: "node-a", ServiceName: "order-service", ElectionName: "order-leader", Addr: "127.0.0.1:18001", LeaseTTL: 6 * time.Second, DrainTimeout: 500 * time.Millisecond}
	cfgB := NodeConfig{ID: "node-b", ServiceName: "order-service", ElectionName: "order-leader", Addr: "127.0.0.1:18002", LeaseTTL: 6 * time.Second, DrainTimeout: 500 * time.Millisecond}

	ctxA, cancelA := context.WithCancel(sigCtx)
	ctxB, cancelB := context.WithCancel(sigCtx)
	defer cancelA()
	defer cancelB()

	errA := make(chan error, 1)
	errB := make(chan error, 1)
	go func() { errA <- runNode(ctxA, cfgA, deps) }()
	go func() { errB <- runNode(ctxB, cfgB, deps) }()

	// 每个节点的退出结果 channel 只收一次：用缓存变量保证只从 channel 读一次（只在主 goroutine 内调用，无并发）。
	var gotA, gotB bool
	var errAVal, errBVal error
	waitNode := func(id string) error {
		if id == "node-a" {
			if !gotA {
				errAVal = waitResult(errA, 15*time.Second)
				gotA = true
			}
			return errAVal
		}
		if !gotB {
			errBVal = waitResult(errB, 15*time.Second)
			gotB = true
		}
		return errBVal
	}

	logger.Info("==> 两个节点已启动：其中一个抢到 leader 执行单活任务，另一个待命")
	// 等首任 leader 出现（最多 5s，或收到外部取消）。
	waitUntilLeader := time.Now().Add(5 * time.Second)
	for getLeader() == "" && sigCtx.Err() == nil && time.Now().Before(waitUntilLeader) {
		time.Sleep(50 * time.Millisecond)
	}
	leader1 := getLeader()
	logger.Info("首任 leader 已选出", "leader", leader1)
	waitOrDone(sigCtx, 2*time.Second)

	var errSum error
	// 若父 ctx 尚未取消（没按 Ctrl+C），演示让【当前真正的 leader】优雅滚动下线，观察另一个节点接管。
	if sigCtx.Err() == nil && leader1 != "" {
		logger.Info("==> 模拟当前 leader 滚动下线：注销注册中心 + 传播窗口 + 任期退出释放租约 → 另一节点应接管", "stopping", leader1)
		if leader1 == "node-a" {
			cancelA()
		} else {
			cancelB()
		}
		errSum = errors.Join(errSum, waitNode(leader1))
		logger.Info("==> 原 leader 已完全退出；继续运行 4s 观察接管后的新 leader（或随时按 Ctrl+C 结束）", "new_leader_now", getLeader())
		waitOrDone(sigCtx, 4*time.Second)
	}

	logger.Info("==> 停止剩余节点，观察干净摘流注销与退出")
	cancelA()
	cancelB()
	errSum = errors.Join(errSum, waitNode("node-a"), waitNode("node-b"))

	// 用未取消的短预算 ctx 查一次注册中心最终快照。
	qctx, cancelQ := context.WithTimeout(context.Background(), 2*time.Second)
	left, err := backend.List(qctx, "order-service")
	cancelQ()
	errSum = errors.Join(errSum, err)

	fmt.Printf("最终注册中心剩余实例数: %d（期望 0，证明两个节点都干净注销了）\n", len(left))
	if errSum != nil {
		logger.Error("scenario finished with errors", "err", errSum)
		os.Exit(1)
	}
	logger.Info("scenario completed cleanly")
}

func waitOrDone(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

func waitResult(ch <-chan error, timeout time.Duration) error {
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case err := <-ch:
		return err
	case <-t.C:
		return fmt.Errorf("node did not return within %s", timeout)
	}
}
