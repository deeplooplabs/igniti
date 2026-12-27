// Package cluster 提供领导者选举与集群单例运行（Singleton 本身是一个 Unit）。
//
// 与 lynx 的根本区别（直接针对 lynx 的跨任期事故 H5）：
//   - Singleton 持有的是 TermFunc（func(ctx) error），不是需要重启的 Service 对象。
//     每次抢到租约都以**全新的 ctx、全新的一次函数调用**执行 TermFunc：任期内的局部变量
//     随调用栈自然创建与销毁，不存在跨任期残留的 doneOnce/runDone/started 状态。
//   - 租约丢失时：先取消任期 termCtx（任务 ctx 与租约直接挂钩），**并等待本次 TermFunc 返回**，
//     之后才释放租约并尝试下一次竞选。宁可不选下一任，也绝不让两个任期并行双跑。
//   - Run 返回前保证当前任期已退出（这样调用栈后续的 defer db.Close() 是安全的）。
package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
)

// ErrLeaseLost 表示租约已不再被当前持有者持有（续期/释放失败）。
var ErrLeaseLost = errors.New("cluster: lease lost")

// Lease 是一份已获得的租约。
type Lease interface {
	// Renew 续期；租约已丢失时返回包含 ErrLeaseLost 的错误。
	Renew(ctx context.Context) error
	// Release 主动释放租约；幂等。
	Release(ctx context.Context) error
}

// Elector 是领导者选举后端契约。
// 实现方负责区分"竞争未成功（继续等待）"与"后端故障（返回非 ctx 错误）"。
type Elector interface {
	// Acquire 竞选 name 的租约，期望租约 TTL 为 ttl。
	// 被他人持有时在内部等待；ctx 取消时返回包含 context.Canceled 的错误。
	Acquire(ctx context.Context, name string, ttl time.Duration) (Lease, error)
}

// TermFunc 是一个任期内的执行体。契约与 Unit.Run 一致：ctx 取消时必须尽快收尾并返回。
// 需要每任期新建的调度器/消费者等状态，都应在本函数体内构造（局部变量）。
type TermFunc func(ctx context.Context) error

// Option 配置 Singleton。
type Option func(*Singleton)

// WithLeaseTTL 设置租约 TTL（默认 15s）。
// 0 = 无合法含义；d <= 0 非法，NewSingleton 时返回错误。
func WithLeaseTTL(d time.Duration) Option {
	return func(s *Singleton) {
		s.ttl = d
	}
}

// WithRenewInterval 设置续期间隔（未传时默认 TTL/3）。
// 0 = 无合法含义；显式传入的 d <= 0 非法，NewSingleton 时返回错误。
func WithRenewInterval(d time.Duration) Option {
	return func(s *Singleton) {
		s.renewEvery = d
		s.renewSet = true
	}
}

// WithClock 注入时间源（默认 clock.Real()）。
func WithClock(c clock.Clock) Option {
	return func(s *Singleton) {
		if c != nil {
			s.clk = c
		}
	}
}

// WithLogger 注入日志器（默认 slog.Default()）。
func WithLogger(l *slog.Logger) Option {
	return func(s *Singleton) {
		if l != nil {
			s.log = l
		}
	}
}

// Singleton 把"领导者选举 + 任期执行"包装成一个 Unit。
type Singleton struct {
	name       string
	elector    Elector
	term       TermFunc
	ttl        time.Duration
	renewEvery time.Duration
	renewSet   bool // 是否显式传入 WithRenewInterval（区分未传与显式 0）
	clk        clock.Clock
	log        *slog.Logger

	mu       sync.Mutex
	started  bool
	preStop  bool
	cancel   context.CancelFunc
	done     chan struct{}
	doneOnce sync.Once
}

// NewSingleton 创建领导者单例运行单元。name 为选举键。
// 选项非法（如 lease TTL 或续期间隔 <= 0）时返回错误。
func NewSingleton(name string, elector Elector, term TermFunc, opts ...Option) (*Singleton, error) {
	s := &Singleton{
		name:    name,
		elector: elector,
		term:    term,
		ttl:     15 * time.Second,
		clk:     clock.Real(),
		log:     slog.Default(),
		done:    make(chan struct{}),
	}
	for _, fn := range opts {
		if fn != nil {
			fn(s)
		}
	}
	if s.ttl <= 0 {
		return nil, fmt.Errorf("cluster: lease ttl must be > 0, got %s", s.ttl)
	}
	if s.renewSet && s.renewEvery <= 0 {
		return nil, fmt.Errorf("cluster: renew interval must be > 0, got %s", s.renewEvery)
	}
	if !s.renewSet {
		s.renewEvery = s.ttl / 3
	}
	return s, nil
}

// Run 阻塞竞选并执行任期，直到外部关停或任期自然结束/出错。
// 返回前保证当前任期函数已经退出（已 join）。
func (s *Singleton) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return errors.New("cluster: Singleton.Run called more than once")
	}
	s.started = true
	if s.preStop {
		s.mu.Unlock()
		s.finish()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.mu.Unlock()

	defer s.finish()
	defer cancel()

	for {
		lease, err := s.elector.Acquire(runCtx, s.name, s.ttl)
		if err != nil {
			if runCtx.Err() != nil || errors.Is(err, context.Canceled) {
				return nil
			}
			return fmt.Errorf("cluster: acquire %q: %w", s.name, err)
		}
		if runCtx.Err() != nil {
			s.releaseQuietly(lease)
			return nil
		}
		s.log.Info("cluster: elected leader", "election", s.name)

		termErr, lost, stop := s.runTerm(runCtx, lease)
		s.releaseQuietly(lease)

		switch {
		case stop || runCtx.Err() != nil:
			return nil // 外部关停：当前任期已 join，安全返回
		case lost:
			// 租约丢失：当前任期已取消并 join、租约已释放，继续竞选下一任期（全新函数调用）
			s.log.Warn("cluster: lease lost, term exited and will re-campaign", "election", s.name)
			continue
		default:
			if termErr != nil && !errors.Is(termErr, context.Canceled) {
				return fmt.Errorf("cluster: term %q: %w", s.name, termErr)
			}
			// 任期自然完成：释放租约并正常结束本 Unit（不影响其他并行 unit）
			return nil
		}
	}
}

// Shutdown 请求结束当前任期并等待 Run 退出，上界为 ctx 预算。
// 若当前任期函数忽略取消而卡死，Shutdown 在预算到期时返回 DeadlineExceeded，
// 但 Singleton.Run 仍会等该任期退出后才返回（绝不带着仍在跑的任期收尾后续资源）。
func (s *Singleton) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.preStop = true
	cancel := s.cancel
	done := s.done
	s.mu.Unlock()

	if cancel == nil {
		s.finish() // Run 尚未开始：直接视为已停止
	} else {
		cancel()
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("cluster: shutdown: %w", ctx.Err())
	}
}

// runTerm 运行一个任期并管理续约。返回 (任期函数错误, 是否租约丢失, 是否外部关停)。
// 所有返回路径都保证 term 函数已经退出（termCh 已收到结果）。
func (s *Singleton) runTerm(runCtx context.Context, lease Lease) (termErr error, lost bool, stop bool) {
	termCtx, termCancel := context.WithCancel(runCtx)
	defer termCancel()

	termCh := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				termCh <- fmt.Errorf("cluster: term panicked: %v\n%s", r, debug.Stack())
			}
		}()
		termCh <- s.term(termCtx)
	}()

	for {
		select {
		case err := <-termCh:
			// 任期自己结束了：不再续期。为避免有人误用（term 瞬间返回 nil 导致忙循环），由调用方决定。
			termCancel()
			return err, false, false

		case <-runCtx.Done():
			termCancel()
			<-termCh
			return nil, false, true

		case <-s.clk.After(s.renewEvery):
			renewTimeout := s.renewEvery
			if half := s.ttl / 2; half < renewTimeout {
				renewTimeout = half
			}
			rctx, rcancel := context.WithTimeout(termCtx, renewTimeout)
			err := lease.Renew(rctx)
			rcancel()
			if err == nil {
				continue
			}
			if runCtx.Err() != nil {
				termCancel()
				<-termCh
				return nil, false, true
			}
			// 租约丢失：先取消任期，然后**必须等任期退出**，绝不并行竞选下一任期
			termCancel()
			return <-termCh, true, false
		}
	}
}

func (s *Singleton) finish() {
	s.doneOnce.Do(func() { close(s.done) })
}

func (s *Singleton) releaseQuietly(lease Lease) {
	// 释放动作本身用短预算、未取消的 ctx，确保在网络仍可用时能把租约还回去
	rctx, rcancel := context.WithTimeout(context.WithoutCancel(context.Background()), 5*time.Second)
	defer rcancel()
	if err := lease.Release(rctx); err != nil {
		s.log.Warn("cluster: release lease returned error", "election", s.name, "err", err)
	}
}
