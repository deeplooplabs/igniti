// 命令 lifecycle 演示 ignite 内核最重要的生命周期语义：
// 自然完成（返回 nil）不拖死其他 Unit、异常失败触发全应用关停并跳过 drain、
// context.Cause 读取停止原因、Shutdown 与 Closer 的执行顺序。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"syscall"
	"time"

	"github.com/deeplooplabs/ignite"
)

// ErrUpstreamDown 是注入的模拟下游故障，测试和外部用 errors.Is 判断。
var ErrUpstreamDown = errors.New("upstream broker unreachable")

type Config struct {
	TickEvery time.Duration // worker 打印心跳的间隔
	DrainWait time.Duration // WithDrainTimeout 传播窗口
	FailAfter time.Duration // >0 时注入一个到点返回错误的 Unit，演示异常关停；0 表示不注入
}

// Hooks 是可选观测点（全部允许为 nil），生产代码与测试共用同一条 run 路径。
type Hooks struct {
	Step    func(step string) // 关键步骤按发生顺序回调
	CauseCh chan<- error      // worker 收到 workCtx 取消时，把 context.Cause(workCtx) 非阻塞投递到这里
}

func main() {
	var failFlag bool
	flag.BoolVar(&failFlag, "fail", false, "2s 后注入一次下游故障，演示异常关停（跳过 drain）")
	flag.Parse() // 命令行参数由 main 解析成普通字段，框架本身从不读 os.Args

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := Config{TickEvery: 500 * time.Millisecond, DrainWait: 300 * time.Millisecond}
	if failFlag {
		cfg.FailAfter = 2 * time.Second
	}

	hooks := Hooks{Step: func(step string) {
		// 用 Debug 级别输出步骤轨迹，避免刷屏；把 WithLevel(slog.LevelDebug) 改成 Info 即可全程观察
		logger.Debug("trace", "step", step)
	}}
	logger.Info("running; press Ctrl+C for graceful shutdown (or pass -fail to see fail-fast)")
	if err := run(context.Background(), cfg, logger, hooks, ignite.WithSignals(os.Interrupt, syscall.SIGTERM)); err != nil {
		logger.Error("exited with error (expected with -fail)", "err", err)
		os.Exit(1)
	}
	logger.Info("clean exit")
}

func run(ctx context.Context, cfg Config, logger *slog.Logger, hooks Hooks, extraOpts ...ignite.Option) error {
	if cfg.TickEvery <= 0 {
		cfg.TickEvery = 500 * time.Millisecond
	}
	if cfg.DrainWait < 0 {
		cfg.DrainWait = 0
	}
	step := func(s string) {
		if hooks.Step != nil {
			hooks.Step(s)
		}
	}

	// 1) 一次性任务：UnitFunc 只有 Run（Shutdown 是 no-op）。
	// 返回 nil 表示"自然完成"——框架不会因此停掉 worker 等其他 Unit（这是与 lynx 的关键差异）。
	migrate := ignite.Named("migrate", ignite.UnitFunc(func(mctx context.Context) error {
		step("migrate:start")
		t := time.NewTimer(100 * time.Millisecond)
		defer t.Stop()
		select {
		case <-mctx.Done():
			return mctx.Err() // 框架已取消 workCtx 后返回 Canceled，内核归一化为正常退出
		case <-t.C:
			step("migrate:done")
			return nil
		}
	}))

	// 2) 常驻 worker：双方法 Unit，收尾只写在 Shutdown 一处（不要在 Run 的取消分支里重复关资源）。
	worker := ignite.Named("worker", ignite.NewUnit(
		func(wctx context.Context) error {
			step("worker:start")
			ticker := time.NewTicker(cfg.TickEvery)
			defer ticker.Stop()
			for {
				select {
				case <-wctx.Done():
					// 停止原因可读：信号/普通 cancel 是 context.Canceled；异常关停是触发错误（带 "unit flaky: " 前缀包装）。
					if hooks.CauseCh != nil {
						select {
						case hooks.CauseCh <- context.Cause(wctx):
						default:
						}
					}
					step("worker:ctx-done")
					return nil
				case <-ticker.C:
					step("worker:tick")
				}
			}
		},
		func(sctx context.Context) error {
			// sctx 永不取消、只有 deadline（ShutdownTimeout 预算）。
			step("worker:shutdown:start")
			t := time.NewTimer(20 * time.Millisecond) // 模拟把内存队列刷到下游
			defer t.Stop()
			select {
			case <-sctx.Done():
				return sctx.Err() // 预算耗尽如实上报，计入 Run 聚合错误
			case <-t.C:
			}
			step("worker:shutdown:done")
			return nil
		},
	))

	units := []ignite.Unit{migrate, worker}
	if cfg.FailAfter > 0 {
		// 3) 故障注入 Unit：非 nil 返回（哪怕只运行一次的任务！）= 失败 → 触发全应用异常关停。
		flaky := ignite.Named("flaky", ignite.UnitFunc(func(fctx context.Context) error {
			t := time.NewTimer(cfg.FailAfter)
			defer t.Stop()
			select {
			case <-fctx.Done():
				return nil
			case <-t.C:
				return fmt.Errorf("simulated failure: %w", ErrUpstreamDown)
			}
		}))
		units = append(units, flaky)
	}

	// 4) 被动资源按依赖先后注册：db 是底层资源，cache 依赖 db，所以先注册 db、后注册 cache。
	// WithClosers 是 LIFO（后进先出）：关闭时先关 cache、再关 db，且在全部 Unit 停止之后执行。
	dbCloser := ignite.CloseFunc(func(context.Context) error { step("close:db"); return nil })
	cacheCloser := ignite.CloseFunc(func(context.Context) error { step("close:cache"); return nil })

	opts := []ignite.Option{
		ignite.WithLogger(logger),
		// drain 动作在「优雅关停」与「全部自然完成」时执行，「异常失败」时跳过（上游已坏，不必再做友好摘流等待）。
		ignite.WithDrain(func(context.Context) error { step("drain:deregister"); return nil }),
		ignite.WithDrainTimeout(cfg.DrainWait),
		ignite.WithShutdownTimeout(5 * time.Second),
		ignite.WithClosers(dbCloser, cacheCloser),
		ignite.WithSignals(os.Interrupt, syscall.SIGTERM),
	}
	// extraOpts 放最后：测试或上层可覆盖信号监听（如传 WithSignals() 关闭）、追加事件 sink 等。
	opts = append(opts, extraOpts...)
	return ignite.Run(ctx, units, opts...)
}
