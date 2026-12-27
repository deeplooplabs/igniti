// Package schedule 提供基于 cron 表达式或固定间隔的任务调度器。
//
// 与 lynx 的区别：
//   - Scheduler 本身就是一个 igniti.Unit（Run/Shutdown），不需要 Init(AppContext)。
//   - 任务 ctx 派生自本次 Run 的 ctx：Run 取消或 Shutdown 触发时，在途任务的 ctx 一定收到取消，
//     不会出现 lynx 里"租约丢失只取消 innerCtx，而任务还在用 AppContext.Context()"的双跑问题。
//   - 不在跨任期之间复用同一个实例：多任期场景（如 cluster.Singleton）请在每次任期函数里
//     新建 Scheduler（它的定时器与在途状态全是局部状态）。
package schedule

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
)

// TaskFunc 是一次任务执行。它必须响应 ctx 的取消。
type TaskFunc func(ctx context.Context) error

// Schedule 是下一次触发时间的计算规则（结构化接口，cron.Schedule 可直接传入）。
type Schedule interface {
	Next(t time.Time) time.Time
}

// Locker 是跨实例互斥锁的显式接缝（Redis / DB / etcd 锁由外部实现）。
// ok == false 表示锁已被其他实例持有，本次触发跳过。
type Locker interface {
	TryLock(ctx context.Context, key string) (release func(ctx context.Context) error, ok bool, err error)
}

// EntryID 是已注册任务的标识。
type EntryID uint64

type entry struct {
	id        EntryID
	name      string
	sched     Schedule
	fn        TaskFunc
	exclusive bool
	immediate bool
	timeout   time.Duration
	locker    Locker
	lockKey   string
	mu        sync.Mutex
	running   bool // 本实例内是否正在执行（exclusive 跳过判定）
}

// TaskOption 配置单个任务。
type TaskOption func(*entry)

// WithExclusive 指定同一进程内上一轮还在执行时跳过本轮（不排队、不并发叠加）。
func WithExclusive() TaskOption { return func(e *entry) { e.exclusive = true } }

// WithImmediate 指定 Run 开始后立即执行第一次（默认等第一个周期结束再执行）。
func WithImmediate() TaskOption { return func(e *entry) { e.immediate = true } }

// WithTaskTimeout 给单次任务执行设置超时预算（ctx 截止）。
// 0 = 无超时（默认）；负数非法，Add 应用选项后返回错误。
func WithTaskTimeout(d time.Duration) TaskOption {
	return func(e *entry) {
		e.timeout = d
	}
}

// WithLock 给任务加跨实例互斥锁（显式传入 Locker，不做类型断言自动发现）。
func WithLock(l Locker, key string) TaskOption {
	return func(e *entry) {
		e.locker = l
		e.lockKey = key
	}
}

// Named 设置任务名（仅用于日志）。
func Named(name string) TaskOption { return func(e *entry) { e.name = name } }

// Option 配置 Scheduler。
type Option func(*Scheduler)

// WithClock 注入时间源（测试用 clock.Fake 精确推进，无需 sleep）。
func WithClock(c clock.Clock) Option {
	return func(s *Scheduler) {
		if c != nil {
			s.clk = c
		}
	}
}

// WithLogger 注入日志器；nil 时使用 slog.Default()（本包从不调用 slog.SetDefault）。
func WithLogger(l *slog.Logger) Option {
	return func(s *Scheduler) {
		if l != nil {
			s.log = l
		}
	}
}

// WithInflightTimeout 设置停止调度后等待在途任务结束的上界（默认 5s）。
// 0 = 零预算（不等待，在途任务继续跑完或被放弃）；负数非法，New 时返回错误。
func WithInflightTimeout(d time.Duration) Option {
	return func(s *Scheduler) {
		s.inflightTimeout = d
	}
}

// Scheduler 是一个 Unit：Run 调度并阻塞，Shutdown 停止触发并等待在途收尾。
type Scheduler struct {
	clk             clock.Clock
	log             *slog.Logger
	inflightTimeout time.Duration

	mu        sync.Mutex
	tasks     map[EntryID]*entry
	nextID    EntryID
	started   bool
	stopped   bool // Run 之前调用了 Shutdown
	runCancel context.CancelFunc

	loopsWG   sync.WaitGroup
	execWG    sync.WaitGroup
	startStop sync.Once
	stopDone  chan struct{}
	done      chan struct{} // Run 返回后关闭（或 Run 前 Shutdown 时关闭）

	afterArmed func() // 仅测试用：定时器已注册到时钟后的同步点，生产为 nil
}

// New 创建调度器。创建后不执行任何任务，直到 Run 被调用。
// 选项非法（如 inflight 超时为负）时返回错误。
func New(opts ...Option) (*Scheduler, error) {
	s := &Scheduler{
		clk:             clock.Real(),
		log:             slog.Default(),
		inflightTimeout: 5 * time.Second,
		tasks:           make(map[EntryID]*entry),
		stopDone:        make(chan struct{}),
		done:            make(chan struct{}),
	}
	for _, fn := range opts {
		if fn != nil {
			fn(s)
		}
	}
	if s.inflightTimeout < 0 {
		return nil, fmt.Errorf("schedule: inflight timeout must not be negative, got %s", s.inflightTimeout)
	}
	return s, nil
}

// Cron 按标准 5 段 cron 表达式（或 @daily / @every 5m 等描述符）注册任务。
// 解析失败在装配期同步返回 error。
func (s *Scheduler) Cron(spec string, fn TaskFunc, opts ...TaskOption) (EntryID, error) {
	sched, err := cron.ParseStandard(spec)
	if err != nil {
		return 0, fmt.Errorf("schedule: invalid cron spec %q: %w", spec, err)
	}
	return s.Add(sched, fn, opts...)
}

// Every 按固定间隔注册任务（第一次触发默认在 d 之后，除非加 WithImmediate）。
func (s *Scheduler) Every(d time.Duration, fn TaskFunc, opts ...TaskOption) (EntryID, error) {
	if d <= 0 {
		return 0, fmt.Errorf("schedule: interval must be > 0, got %s", d)
	}
	return s.Add(everySchedule(d), fn, opts...)
}

// Add 按自定义 Schedule 注册任务。
func (s *Scheduler) Add(sched Schedule, fn TaskFunc, opts ...TaskOption) (EntryID, error) {
	if sched == nil || fn == nil {
		return 0, errors.New("schedule: schedule and task fn are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.stopped {
		return 0, errors.New("schedule: cannot add tasks after Run or Shutdown")
	}
	e := &entry{sched: sched, fn: fn}
	for _, fnOpt := range opts {
		if fnOpt != nil {
			fnOpt(e)
		}
	}
	if e.timeout < 0 {
		return 0, fmt.Errorf("schedule: task timeout must not be negative, got %s", e.timeout)
	}
	if e.name == "" {
		e.name = fmt.Sprintf("task-%d", s.nextID+1)
	}
	s.nextID++
	e.id = s.nextID
	s.tasks[e.id] = e
	return e.id, nil
}

// Remove 移除任务：不再触发新执行；已在执行的那一次不中断，正常收尾。
func (s *Scheduler) Remove(id EntryID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.tasks[id]
	delete(s.tasks, id)
	return ok
}

// Run 开始调度并阻塞直到 ctx 取消或 Shutdown 被调用。
// 一个实例只能 Run 一次；多任期请每次任期新建 Scheduler。
func (s *Scheduler) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return errors.New("schedule: Run called more than once (create a new Scheduler per term)")
	}
	if s.stopped {
		// Run 前 Shutdown 已关闭 done：置位守卫，之后的 Run 返回错误而不是重复 close panic。
		s.started = true
		s.mu.Unlock()
		close(s.done)
		return nil
	}
	s.started = true
	runCtx, runCancel := context.WithCancel(ctx)
	s.runCancel = runCancel
	tasks := make([]*entry, 0, len(s.tasks))
	for _, t := range s.tasks {
		tasks = append(tasks, t)
	}
	s.mu.Unlock()

	defer close(s.done)

	for _, t := range tasks {
		s.loopsWG.Add(1)
		go func(t *entry) {
			defer s.loopsWG.Done()
			s.loop(runCtx, t)
		}(t)
	}

	<-runCtx.Done()
	s.beginStop(runCancel)
	s.awaitInflight(runCtx, s.inflightTimeout)
	return nil
}

// Shutdown 停止触发新任务，取消任务 ctx，并在 ctx 预算内等待在途任务结束。
// 预算耗尽仍有任务未退出时返回包含 ctx.Err() 的错误。幂等。
func (s *Scheduler) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if !s.started {
		s.stopped = true
	}
	cancel := s.runCancel
	s.mu.Unlock()

	s.beginStop(cancel)
	select {
	case <-s.stopDone:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("schedule: shutdown: %w", ctx.Err())
	}
}

func (s *Scheduler) beginStop(cancel context.CancelFunc) {
	s.startStop.Do(func() {
		if cancel != nil {
			cancel()
		}
		go func() {
			// 先等所有 loop 退出：此后不会再有 execWG.Add，杜绝 Add/Wait 竞态。
			s.loopsWG.Wait()
			s.execWG.Wait()
			close(s.stopDone)
		}()
	})
}

func (s *Scheduler) awaitInflight(ctx context.Context, budget time.Duration) {
	if budget <= 0 {
		select {
		case <-s.stopDone:
		default:
			s.log.Error("schedule: inflight timeout is 0, in-flight tasks still running")
		}
		return
	}
	select {
	case <-s.stopDone:
	case <-s.clk.After(budget):
		s.log.Error("schedule: inflight budget exhausted, some tasks still running", "budget", budget)
	}
}

func (s *Scheduler) loop(ctx context.Context, t *entry) {
	// 用户提供的 Schedule / Clock 在 Next/After 里 panic 时 recover 记日志并结束本任务的 loop，
	// 不让 panic 打崩进程（与任务 fn 的 recover 对称）。
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("schedule: schedule panicked", "task", t.name, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	immediate := t.immediate // 纯局部变量：实例不会跨 Run 复用
	for {
		if !s.has(t.id) {
			return
		}
		if !immediate {
			now := s.clk.Now()
			next := t.sched.Next(now)
			if next.IsZero() || !next.After(now) {
				s.log.Error("schedule: schedule produced non-advancing Next", "task", t.name, "next", next)
				return
			}
			armed := s.clk.After(next.Sub(now))
			if s.afterArmed != nil {
				s.afterArmed()
			}
			select {
			case <-ctx.Done():
				return
			case <-armed:
			}
		}
		immediate = false

		if !s.has(t.id) { // 醒来时已被 Remove：不再执行
			return
		}
		select {
		case <-ctx.Done():
			return
		default:
		}

		s.execWG.Add(1)
		go func() {
			defer s.execWG.Done()
			s.execute(ctx, t)
		}()
	}
}

func (s *Scheduler) has(id EntryID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.tasks[id]
	return ok
}

func (s *Scheduler) execute(ctx context.Context, t *entry) {
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("schedule: task panicked", "task", t.name, "panic", r, "stack", string(debug.Stack()))
		}
	}()

	// 1) 本实例互斥：上一轮未结束则跳过
	t.mu.Lock()
	if t.exclusive && t.running {
		t.mu.Unlock()
		s.log.Debug("schedule: skip overlapping run", "task", t.name)
		return
	}
	t.running = true
	t.mu.Unlock()
	defer func() {
		t.mu.Lock()
		t.running = false
		t.mu.Unlock()
	}()

	execCtx := ctx
	if t.timeout > 0 {
		var cancel context.CancelFunc
		execCtx, cancel = context.WithTimeout(ctx, t.timeout)
		defer cancel()
	}

	// 2) 跨实例锁：拿不到则跳过本轮；释放用未取消的短预算 ctx，保证释放动作本身能发出去
	if t.locker != nil {
		release, ok, err := t.locker.TryLock(execCtx, t.lockKey)
		if err != nil {
			s.log.Warn("schedule: try lock failed, skip run", "task", t.name, "err", err)
			return
		}
		if !ok {
			s.log.Debug("schedule: lock held by another instance, skip run", "task", t.name)
			return
		}
		if release != nil {
			defer func() {
				rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer rcancel()
				if err := release(rctx); err != nil {
					s.log.Warn("schedule: release lock failed", "task", t.name, "err", err)
				}
			}()
		}
	}

	if err := t.fn(execCtx); err != nil && !errors.Is(err, context.Canceled) {
		s.log.Warn("schedule: task failed", "task", t.name, "err", err)
	}
}

type everySchedule time.Duration

func (d everySchedule) Next(t time.Time) time.Time { return t.Add(time.Duration(d)) }
