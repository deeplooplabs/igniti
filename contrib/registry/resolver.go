package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
)

// ErrResolverClosed 在 Resolver.Close 之后的 Get/GetAll/Subscribe 上返回；
// Subscribe 返回的 Watcher 在 Resolver 关闭后 Next 同样返回它。
var ErrResolverClosed = errors.New("registry: resolver closed")

const (
	// watchBackoffMin / watchBackoffMax 是 Watch 断开后指数退避重连的上下限。
	watchBackoffMin = 1 * time.Second
	watchBackoffMax = 30 * time.Second
)

// ResolverOption 配置 Resolver。
type ResolverOption func(*Resolver)

// WithPicker 替换默认的 RoundRobinPicker；nil 非法，NewResolver 时报错。
func WithPicker(p Picker) ResolverOption {
	return func(r *Resolver) {
		r.picker = p // nil 由 NewResolver 统一校验
	}
}

// WithStaleMaxAge 设置缓存快照的最大陈旧年龄，默认 60s（= 2 × 默认
// heartbeat_ttl）。Watch 断开期间可继续提供最后一次成功快照
// （stale-while-revalidate），年龄超过该上限即丢弃，Get 返回 ErrNoInstance，
// 禁止分区后无限供应死实例。必须为正数，否则 NewResolver 时报错。
func WithStaleMaxAge(d time.Duration) ResolverOption {
	return func(r *Resolver) {
		r.staleMaxAge = d
	}
}

// WithPollInterval 设置 Watch 不可用时的轮询间隔，默认 15s。
// Watch 建立失败后按该间隔 List，并在下个周期重试 Watch。
// 必须为正数，否则 NewResolver 时报错。
func WithPollInterval(d time.Duration) ResolverOption {
	return func(r *Resolver) {
		r.pollInterval = d
	}
}

// WithResolverLogger 注入 Resolver 内部日志（stale 丢弃 warn、watch 重连
// debug）。缺省回退 slog.Default()，绝不修改全局；nil 时同样保持默认
// （对齐包内 WithLogger 惯例）。
func WithResolverLogger(l *slog.Logger) ResolverOption {
	return func(r *Resolver) {
		if l != nil {
			r.logger = l
		}
	}
}

// WithResolverClock 注入时间源（默认 clock.Real()）：缓存 updatedAt 记录
// 与 stale 判定都经它，测试可用 clock.Fake 确定性断言 stale 边界（不再
// sleep 真实时间）。nil 非法，NewResolver 时报错。
func WithResolverClock(c clock.Clock) ResolverOption {
	return func(r *Resolver) {
		r.clock = c
	}
}

// Resolver 是带进程内缓存的客户端发现：每个服务名一条缓存 +
// 一个后台 watch goroutine（Watch 失败时回退轮询）。
// 并发安全；Close 幂等。
type Resolver struct {
	d            Discovery
	picker       Picker
	staleMaxAge  time.Duration
	pollInterval time.Duration
	logger       *slog.Logger
	clock        clock.Clock

	mu      sync.Mutex
	entries map[string]*cacheEntry // key = 服务名：同进程内不同 Filter 共享一条缓存与一个 watch goroutine
	closed  bool

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	wg     sync.WaitGroup
}

// NewResolver 返回基于 d 的 Resolver。默认 RoundRobinPicker，Filter 零值
// （只 Passing），stale 上限 60s（2 × 默认 heartbeat_ttl），轮询间隔 15s。
// d 为 nil、或选项非法（picker/clock 为 nil、stale 上限/轮询间隔非正数）
// 时返回错误——非法值在构造期报错，不静默忽略。
func NewResolver(d Discovery, opts ...ResolverOption) (*Resolver, error) {
	if d == nil {
		return nil, errors.New("registry: discovery is required")
	}
	r := &Resolver{
		d:            d,
		picker:       RoundRobinPicker(),
		staleMaxAge:  60 * time.Second,
		pollInterval: 15 * time.Second,
		logger:       slog.Default(),
		clock:        clock.Real(),
		entries:      make(map[string]*cacheEntry),
		done:         make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	if r.picker == nil {
		return nil, errors.New("registry: picker must not be nil")
	}
	if r.staleMaxAge <= 0 {
		return nil, fmt.Errorf("registry: stale max age must be positive, got %s", r.staleMaxAge)
	}
	if r.pollInterval <= 0 {
		return nil, fmt.Errorf("registry: poll interval must be positive, got %s", r.pollInterval)
	}
	if r.clock == nil {
		return nil, errors.New("registry: clock must not be nil")
	}
	r.ctx, r.cancel = context.WithCancel(context.Background())
	return r, nil
}

// Get 按 filter 过滤缓存后由 Picker 选一条实例。空服务名返回 ErrBadName；
// 过滤后为空返回 ErrNoInstance。缓存未填充时同步 List 一次。
func (r *Resolver) Get(ctx context.Context, name string, filter Filter) (Instance, error) {
	insts, err := r.lookup(ctx, name, filter)
	if err != nil {
		return Instance{}, err
	}
	return r.picker.Pick(insts) // Pick 空切片返回 ErrNoInstance
}

// GetAll 返回按 filter 过滤后的全部缓存实例。后端空切片视为
// 「当前无实例」，返回 ([], nil)，不引入 ErrNotFound。
func (r *Resolver) GetAll(ctx context.Context, name string, filter Filter) ([]Instance, error) {
	return r.lookup(ctx, name, filter)
}

// Close 停掉全部 watch goroutine 并拒绝后续读取与订阅；幂等，返回 nil。
func (r *Resolver) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()
	close(r.done)
	r.cancel() // 解除阻塞中的 Watcher.Next / 订阅 Next
	r.wg.Wait()
	return nil
}

// lookup 是 Get/GetAll 的公共读路径。
func (r *Resolver) lookup(ctx context.Context, name string, filter Filter) ([]Instance, error) {
	if name == "" {
		return nil, ErrBadName
	}
	e, ok := r.entryFor(name)
	if !ok {
		return nil, ErrResolverClosed
	}
	if err := r.ensureFilled(ctx, name, e); err != nil {
		return nil, err
	}
	insts, err := r.snapshot(name, e)
	if err != nil {
		return nil, err
	}
	out := make([]Instance, 0, len(insts))
	for _, inst := range insts {
		if MatchFilter(filter, inst) {
			out = append(out, cloneInstance(inst))
		}
	}
	return out, nil
}

// entryFor 取该服务名的缓存条目，不存在时创建并启动 watch goroutine。
func (r *Resolver) entryFor(name string) (*cacheEntry, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, false
	}
	e, ok := r.entries[name]
	if !ok {
		e = &cacheEntry{clock: r.clock}
		r.entries[name] = e
		r.wg.Add(1)
		go r.watchLoop(name, e)
	}
	return e, true
}

// ensureFilled 在缓存未填充时同步 List 一次（首个 Get 不等待 watch 首轮
// 推送）。并发首个 Get 可能重复拉取，结果等价，不加锁串行化。
//
// 已知权衡（承 lynx RC-22，接受）：本方法与 watchLoop 并发写同一
// cacheEntry，交错时缓存可能短暂回退到稍旧的快照（store 非原子读-改-写）。
// 下一次 watch 推送即收敛；不引入额外同步的原因是读路径无锁快照的性能
// 收益与该窗口（毫秒级、自愈）不成正比。
func (r *Resolver) ensureFilled(ctx context.Context, name string, e *cacheEntry) error {
	e.mu.RLock()
	filled := e.filled
	e.mu.RUnlock()
	if filled {
		return nil
	}
	insts, err := r.d.List(ctx, name)
	if err != nil {
		return err
	}
	e.store(insts)
	return nil
}

// snapshot 返回未做调用方 Filter 的缓存快照。快照年龄超过 staleMaxAge
// 时丢弃（打 warn，只打一次）并返回 ErrNoInstance。
func (r *Resolver) snapshot(name string, e *cacheEntry) ([]Instance, error) {
	e.mu.RLock()
	insts, filled, updatedAt := e.instances, e.filled, e.updatedAt
	e.mu.RUnlock()
	if !filled {
		return nil, ErrNoInstance
	}
	now := r.clock.Now()
	if now.Sub(updatedAt) <= r.staleMaxAge {
		return insts, nil
	}
	e.mu.Lock()
	if e.instances != nil && now.Sub(e.updatedAt) > r.staleMaxAge {
		r.logger.Warn("registry: resolver dropped stale snapshot",
			"service", name,
			"age", now.Sub(e.updatedAt).Round(time.Millisecond),
			"stale_max_age", r.staleMaxAge)
		e.instances = nil
	}
	e.mu.Unlock()
	return nil, ErrNoInstance
}

// watchLoop 维护单个服务名的缓存：首选 Watch 推送；Next 出错按
// 1s–30s 指数退避重连；Watch 建立失败回退按 pollInterval 轮询
// List 并在下个周期重试 Watch。
func (r *Resolver) watchLoop(name string, e *cacheEntry) {
	defer r.wg.Done()
	backoff := watchBackoffMin
	for {
		select {
		case <-r.done:
			return
		default:
		}
		w, err := r.d.Watch(r.ctx, name)
		if err != nil {
			// Watch 不可用（如 DNS 式后端）：本轮直接轮询一次。
			if insts, gerr := r.d.List(r.ctx, name); gerr == nil {
				e.store(insts)
			}
			if !r.sleep(r.pollInterval) {
				return
			}
			continue
		}
		closed, received := r.consume(name, w, e)
		// 无论因何退出会话都 Close：closed 路径（Resolver 关闭）此前直接
		// return 不调 Close 的话，后端 watcher 条目会永久残留，此后的
		// Register/Deregister 持续向死 watcher 推送（泄漏，承 lynx RC-04）。
		_ = w.Close()
		if closed {
			return
		}
		// Watch 断开：退避重连，期间读路径继续提供最后一次成功快照，
		// 直至年龄超过 staleMaxAge 被丢弃。收到过快照的会话视为健康
		// 连接，重置退避；从未收到快照的反复断开则按 1s–30s 增长。
		if received {
			backoff = watchBackoffMin
		}
		if !r.sleep(backoff) {
			return
		}
		backoff = min(backoff*2, watchBackoffMax)
	}
}

// consume 消费 Watcher 推送直至出错或 Resolver 关闭。
// 空快照同样立即生效（服务下线），不回退旧非空列表。
// closed=true 表示 Resolver 已关闭；received 报告本会话是否收到过快照。
func (r *Resolver) consume(name string, w Watcher, e *cacheEntry) (closed, received bool) {
	for {
		snap, err := w.Next(r.ctx)
		if err != nil {
			select {
			case <-r.done:
				return true, received
			default:
			}
			if errors.Is(err, context.Canceled) {
				return true, received
			}
			r.logger.Debug("registry: resolver watch error, reconnecting",
				"service", name, "error", err)
			return false, received
		}
		e.store(snap)
		received = true
	}
}

// sleep 睡眠 d，期间 Resolver 关闭则返回 false。
func (r *Resolver) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-r.done:
		return false
	case <-t.C:
		return true
	}
}

// cacheEntry 是单个服务名的缓存条目：最近一次成功快照及其时间，
// 外加消费侧订阅（Subscribe）表。
type cacheEntry struct {
	mu        sync.RWMutex
	instances []Instance // 全量快照（含非 Passing），Filter 在订阅/读路径应用
	updatedAt time.Time
	filled    bool
	clock     clock.Clock
	// subs 是订阅者表：store 对每个订阅应用其 Filter 后 Push（缓冲 1
	// 最新替换）——慢订阅者总是拿到最新快照，不排队陈旧快照。
	// nextSubID 自增分配、不复用。
	subs      map[uint64]*subscription
	nextSubID uint64
}

// store 写入新快照。空切片也是合法快照（服务下线），立即生效。
// store 是缓存变更的唯一入口（watchLoop 推送、轮询回退、ensureFilled
// 同步首填全部经此），因此也是订阅通知的唯一触发点。
func (e *cacheEntry) store(insts []Instance) {
	e.mu.Lock()
	e.instances = insts
	e.filled = true
	e.updatedAt = e.clock.Now()
	for _, sub := range e.subs {
		sub.push(insts)
	}
	e.mu.Unlock()
}

// addSub 注册订阅者；缓存已填充时预推一份当前过滤快照（Subscribe 契约：
// 首个 Next 立即返回当前快照；未填充时首个 Next 等待首次 store）。
func (e *cacheEntry) addSub(r *Resolver, filter Filter) *subscription {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.subs == nil {
		e.subs = make(map[uint64]*subscription)
	}
	e.nextSubID++
	sub := &subscription{r: r, e: e, id: e.nextSubID, filter: filter}
	sub.base = NewWatcherBase[Instance](r.ctx, func() { e.removeSub(sub.id) })
	e.subs[sub.id] = sub
	if e.filled {
		sub.push(e.instances)
	}
	return sub
}

// removeSub 注销订阅者（Close 路径），此后 store 不再向其发信号。
func (e *cacheEntry) removeSub(id uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.subs, id)
}

// Subscribe 订阅服务实例集变化（缓存层订阅）：后端 Watch 推送/轮询
// 兜底已由 Resolver 内部维护，订阅者对后端形态无感（DNS 式后端下缓存由
// 轮询维护，同样触发通知）。契约与 Watcher 同构：
//
//   - 缓存已填充时首个 Next 立即返回当前快照；未填充则等待首次 store；
//   - 后续 Next 返回最近一次规范快照变化；慢消费者不排队陈旧快照（推送
//     缓冲 1 最新替换，总是最新）；空切片同样是合法推送（服务下线立即
//     生效）；与已投递快照规范相等的变化不重复推送；
//   - 快照已按 filter 过滤（MatchFilter 语义）并深拷贝为规范快照（与
//     Get 的「快照副本，调用方可原地改」契约一致），与 Watch/GetAll
//     读路径语义一致；每个服务名共享一条缓存与推送源，过滤在订阅边界应用；
//   - Close 退订且幂等，之后 Next 返回 ErrClosed（Watcher 契约）；
//     Resolver.Close 后 Next 返回 ErrResolverClosed（订阅自身关闭的
//     裁决优先）；调用方 ctx 取消唤醒阻塞中的 Next，返回 ctx.Err()。
//
// stale 丢弃（快照超龄）不触发通知（last-known 语义）：与 gRPC resolver
// "解析出错保留上次状态"的惯例一致，由消费方自行处理；后端恢复后下一次
// store 自动推送，订阅不丢。
func (r *Resolver) Subscribe(name string, filter Filter) (Watcher, error) {
	if name == "" {
		return nil, ErrBadName
	}
	e, ok := r.entryFor(name)
	if !ok {
		return nil, ErrResolverClosed
	}
	return e.addSub(r, filter), nil
}

// subscription 是 Subscribe 返回的缓存订阅，实现 Watcher。
type subscription struct {
	r      *Resolver
	e      *cacheEntry
	id     uint64
	filter Filter
	base   *WatcherBase[Instance]

	mu       sync.Mutex
	last     []Instance // 已投递的最新规范快照（深拷贝副本）
	hasState bool       // 是否已建立基线（未建立时首次推送必投递）
}

// Next 阻塞至缓存变化并返回已过滤的最新快照（语义见 Subscribe）。
func (s *subscription) Next(ctx context.Context) ([]Instance, error) {
	insts, err := s.base.Next(ctx, nil)
	if err != nil && errors.Is(err, context.Canceled) && ctx.Err() == nil {
		// 生命周期 ctx（Resolver）取消而调用方 ctx 未取消：Resolver 已关闭。
		return nil, ErrResolverClosed
	}
	return insts, err
}

// push 应用订阅 Filter、深拷贝为规范快照后推送（store 持缓存锁调用；
// Push 非阻塞）：与 Get 的「快照副本」契约一致，消除订阅者原地修改污染
// 共享缓存；与已投递快照规范相等则不推送。
func (s *subscription) push(insts []Instance) {
	snap := canonicalSnapshot(filterInstances(s.filter, insts))
	s.mu.Lock()
	if s.hasState && snapshotsEqual(s.last, snap) {
		s.mu.Unlock()
		return
	}
	s.last = snap
	s.hasState = true
	s.mu.Unlock()
	s.base.Push(snap)
}

// Close 注销订阅并唤醒阻塞中的 Next；幂等，返回 nil。之后 Next 返回
// ErrClosed（Watcher 契约）。
func (s *subscription) Close() error {
	// base.Close 幂等（onStop 恰好执行一次 → removeSub 一次）。
	return s.base.Close()
}
