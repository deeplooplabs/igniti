package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
)

// Config 是被测服务的纯配置值。
type Config struct {
	Interval time.Duration // 心跳间隔（> 0）
}

// Deps 把被测服务需要的全部外部依赖显式摆在签名上（时钟、健康检查、摘流动作、被动资源）。
// 不藏全局变量、不读环境变量，因此每个测试都可以独立构造一份互不影响的依赖。
type Deps struct {
	Health     *igniti.Health                  // 可选：外部传入同一个 Health 实例以便挂到 HTTP handler 上；nil 时内部新建
	Clock      clock.Clock                     // 必填：生产传 clock.Real()，测试传 clock.NewFake(...)
	Logger     *slog.Logger                    // 可选：传入 WithLogger
	Check      func(ctx context.Context) error // 可选：注册名为 "backend" 的健康检查
	OnBeat     func()                          // 可选：每次心跳触发后调用（测试观测点）
	OnArmed    func()                          // 可选：每次向 Clock 注册好下一次 After 后调用（Fake 时钟同步点）
	Drain      func(ctx context.Context) error // 可选：挂到 WithDrain 的摘流函数
	Closers    []igniti.Closer                 // 可选：挂到 WithClosers 的被动资源（LIFO 关闭）
	ExtraUnits []igniti.Unit                   // 可选：额外挂载的 Unit（测试中用来注入故障/panic）
}

// run 是被测入口：返回普通 error，不碰全局状态、不调 os.Exit。
func run(ctx context.Context, cfg Config, deps Deps, extraOpts ...igniti.Option) error {
	if cfg.Interval <= 0 {
		return errors.New("interval must be positive")
	}
	if deps.Clock == nil {
		return errors.New("deps.Clock is required (pass clock.Real() or clock.NewFake(...))")
	}

	h := deps.Health
	if h == nil {
		h = igniti.NewHealth()
	}
	if deps.Check != nil {
		if err := h.Register("backend", deps.Check); err != nil {
			return err
		}
	}

	beat := igniti.Named("heartbeat", igniti.UnitFunc(func(bctx context.Context) error {
		for {
			timer := deps.Clock.After(cfg.Interval)
			if deps.OnArmed != nil {
				deps.OnArmed() // 先注册定时器、再通知测试线程推进 Fake，消除"还没注册就 Advance"的竞态
			}
			select {
			case <-bctx.Done():
				return nil
			case <-timer:
				if deps.OnBeat != nil {
					deps.OnBeat()
				}
			}
		}
	}))

	units := append([]igniti.Unit{beat}, deps.ExtraUnits...)
	opts := []igniti.Option{
		igniti.WithHealth(h),
		igniti.WithShutdownTimeout(5 * time.Second),
	}
	if deps.Logger != nil {
		opts = append(opts, igniti.WithLogger(deps.Logger))
	}
	if deps.Drain != nil {
		opts = append(opts, igniti.WithDrain(deps.Drain))
	}
	if len(deps.Closers) > 0 {
		opts = append(opts, igniti.WithClosers(deps.Closers...))
	}
	opts = append(opts, extraOpts...)
	return igniti.Run(ctx, units, opts...)
}
