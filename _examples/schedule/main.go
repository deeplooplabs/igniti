// 命令 schedule 演示 Scheduler 作为 Unit 的定时任务调度：
// Every / Cron、WithExclusive 本机防重入、WithTaskTimeout 任务超时、WithLock 跨实例锁接缝与优雅关停。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
	"github.com/deeplooplabs/igniti/contrib/schedule"
)

// memLocker 是 schedule.Locker 的内存演示实现。
// 生产环境把 TryLock 换成 Redis SET NX PX / etcd 锁 / DB 咨询锁即可，调用代码一行不改。
// 注意它只在本进程内互斥；跨进程互斥必须用共享的外部后端实现。
type memLocker struct {
	mu   sync.Mutex
	held map[string]bool
}

func newMemLocker() *memLocker {
	return &memLocker{held: make(map[string]bool)}
}

func (l *memLocker) TryLock(ctx context.Context, key string) (func(context.Context) error, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held[key] {
		return nil, false, nil // 锁被占用：ok=false，本次触发跳过（不排队、不阻塞后续周期）
	}
	l.held[key] = true
	release := func(context.Context) error {
		l.mu.Lock()
		delete(l.held, key)
		l.mu.Unlock()
		return nil
	}
	return release, true, nil
}

type Config struct {
	HeartbeatEvery  time.Duration // 心跳任务间隔
	SlowEvery       time.Duration // 慢任务触发间隔
	SlowWork        time.Duration // 慢任务单次耗时（故意大于 SlowEvery 以演示防重入）
	CleanupEvery    time.Duration // 带锁清理任务间隔（用 @every 描述符演示 Cron 注册）
	InflightTimeout time.Duration // schedule 自身 Run 收到取消后等在途任务的预算（WithInflightTimeout）
}

func defaultConfig() Config {
	return Config{
		HeartbeatEvery:  2 * time.Second,
		SlowEvery:       1 * time.Second,
		SlowWork:        1500 * time.Millisecond,
		CleanupEvery:    5 * time.Second,
		InflightTimeout: 2 * time.Second,
	}
}

type Deps struct {
	Logger *slog.Logger
	Clock  clock.Clock     // 可选：nil 用真实时钟；测试注入 clock.Fake
	Locker schedule.Locker // 可选：跨实例锁接缝（共享给多个 Scheduler 即模拟跨实例互斥）
}

func buildScheduler(cfg Config, deps Deps) (*schedule.Scheduler, error) {
	opts := []schedule.Option{schedule.WithInflightTimeout(cfg.InflightTimeout)}
	if deps.Logger != nil {
		opts = append(opts, schedule.WithLogger(deps.Logger))
	}
	if deps.Clock != nil {
		opts = append(opts, schedule.WithClock(deps.Clock))
	}
	sched, err := schedule.New(opts...)
	if err != nil {
		return nil, err
	}

	// 1) 简单间隔任务：WithImmediate 让 Run 开始后立刻先跑一次，之后按周期触发。
	if _, err := sched.Every(cfg.HeartbeatEvery, func(ctx context.Context) error {
		deps.Logger.InfoContext(ctx, "heartbeat task running", "ts", time.Now().Format(time.RFC3339))
		return nil
	}, schedule.Named("heartbeat"), schedule.WithImmediate()); err != nil {
		return nil, err
	}

	// 2) 慢任务 + 本实例防重入：每 1s 触发一次，但每次要干 1.5s 的活。
	// 不加 WithExclusive 会越叠越多；加了之后上一轮未结束本轮直接跳过（日志为 Debug 级别 skip overlapping run）。
	// WithTaskTimeout 给单次任务独立 ctx 截止时间；任务函数必须响应 ctx.Done() 才能干净收尾。
	if _, err := sched.Every(cfg.SlowEvery, func(ctx context.Context) error {
		start := time.Now()
		deps.Logger.Info("slow task started", "start", start.Format(time.TimeOnly))
		t := time.NewTimer(cfg.SlowWork)
		defer t.Stop()
		select {
		case <-ctx.Done():
			// ctx.Err() 可能是任务自身超时（DeadlineExceeded），也可能是停机/锁续约取消（Canceled）
			deps.Logger.Warn("slow task interrupted by ctx", "err", ctx.Err())
			return ctx.Err()
		case <-t.C:
			deps.Logger.Info("slow task finished", "elapsed", time.Since(start).Round(time.Millisecond).String())
			return nil
		}
	}, schedule.Named("slow-exclusive"), schedule.WithExclusive(), schedule.WithTaskTimeout(5*time.Second)); err != nil {
		return nil, err
	}

	// 3) 跨实例互斥任务：Cron 使用 robfig/cron ParseStandard（支持标准 5 段分/时/日/月/周，以及 @every / @daily 等描述符）。
	// 注意不支持 6 段“秒级 cron 表达式”；需要秒级精度请用 Every 或 "@every 5s"。
	locker := deps.Locker
	if locker == nil {
		locker = newMemLocker()
	}
	if _, err := sched.Cron(fmt.Sprintf("@every %s", cfg.CleanupEvery.String()), func(ctx context.Context) error {
		deps.Logger.Info("locked cleanup task running (only one lock holder across instances)")
		return nil
	}, schedule.Named("locked-cleanup"), schedule.WithLock(locker, "cleanup-lock")); err != nil {
		return nil, err
	}

	return sched, nil
}

func run(ctx context.Context, cfg Config, deps Deps, extraOpts ...igniti.Option) error {
	if deps.Logger == nil {
		deps.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	sched, err := buildScheduler(cfg, deps)
	if err != nil {
		return err
	}
	opts := []igniti.Option{
		igniti.WithLogger(deps.Logger),
		// 停止语义：Shutdown 停止新触发、取消任务 ctx 并等在途任务退出；预算就是 ShutdownTimeout。
		// 因此必须给 ShutdownTimeout 留出大于常见任务收尾时间的余量（示例默认 10s）。
		igniti.WithShutdownTimeout(10 * time.Second),
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM),
	}
	opts = append(opts, extraOpts...)
	return igniti.Run(ctx, []igniti.Unit{igniti.Named("scheduler", sched)}, opts...)
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	fmt.Println("schedule demo running (press Ctrl+C to stop gracefully; ignores overlapping slow tasks)...")
	if err := run(context.Background(), defaultConfig(), Deps{Logger: logger}); err != nil {
		if !errors.Is(err, context.Canceled) {
			logger.Error("exited with error", "err", err)
			os.Exit(1)
		}
	}
}
