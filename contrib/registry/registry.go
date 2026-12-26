// Package registry 提供服务注册、发现与监听器（Registrar 本身是一个 Unit）。
//
// 与 lynx 的区别：
//   - 显式契约，不做接口断言自动报名（不会自动挂 OnDrain、不会自动进健康检查）。
//     要在摘流阶段摘流（注销服务），在装配点显式写：ignite.WithDrain(reg.Deregister)。
//   - Instance.Addr 是构造时给定的字符串：配合"提前 net.Listen"，端口在 Run 之前就确定，
//     不需要 Ready 接口、AdvertiseAddr，也不需要 50ms 轮询等待端点。
//   - Registrar.Run 的 ctx 取消只停止心跳循环；真正的注销动作由 Shutdown / Deregister 执行，
//     预算来自 Shutdown 的 ctx（不是已取消的 Run ctx）。
package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// ErrClosed 表示 Watcher 已被关闭。
var ErrClosed = errors.New("registry: watcher closed")

// Instance 是一个服务实例。
type Instance struct {
	ID       string
	Name     string
	Addr     string // host:port 形式
	Metadata map[string]string
}

// Validate 校验实例必填字段。
func (i Instance) Validate() error {
	if i.Name == "" {
		return errors.New("registry: instance name is required")
	}
	if i.ID == "" {
		return errors.New("registry: instance id is required")
	}
	if i.Addr == "" {
		return errors.New("registry: instance addr is required")
	}
	return nil
}

// Backend 是注册中心后端契约。
//
// 幂等要求：Register 重复注册同一 ID 视为覆盖更新；Deregister 注销不存在的 ID 视为成功。
// Deregister 必须支持在 ctx 预算内返回。
type Backend interface {
	Register(ctx context.Context, inst Instance) error
	Heartbeat(ctx context.Context, inst Instance) error
	Deregister(ctx context.Context, inst Instance) error
}

// Discovery 是服务发现契约。
type Discovery interface {
	List(ctx context.Context, service string) ([]Instance, error)
	Watch(ctx context.Context, service string) (Watcher, error)
}

// Watcher 监听服务实例列表变更。
// Next 在每次变更时返回**最新全量快照**（中间多次快速变更会合并，调用方不会读到旧快照）；
// Close 幂等；关闭后 Next 返回 ErrClosed。
type Watcher interface {
	Next(ctx context.Context) ([]Instance, error)
	Close() error
}

// Option 配置 Registrar。
type Option func(*Registrar)

// WithHeartbeatInterval 设置周期心跳间隔；0 = 不主动发心跳（默认，由后端 TTL 机制自管或自行开启）；
// 负数非法，NewRegistrar 时返回错误。
func WithHeartbeatInterval(d time.Duration) Option {
	return func(r *Registrar) {
		r.hbInterval = d
	}
}

// WithHeartbeatTimeout 设置单次心跳请求的超时预算（默认 5s）。
// 0 = 零预算（生效，心跳请求不带宽限）；负数非法，NewRegistrar 时返回错误。
func WithHeartbeatTimeout(d time.Duration) Option {
	return func(r *Registrar) {
		r.hbTimeout = d
	}
}

// WithHeartbeatFatal 设置心跳失败是否致命：
// false（默认）：记录 Warn 并在下个周期重试（注册中心短暂抖动不拖垮服务）；
// true：Run 返回错误，触发全应用关停。
func WithHeartbeatFatal(fatal bool) Option {
	return func(r *Registrar) { r.hbFatal = fatal }
}

// WithLogger 注入日志器（默认 slog.Default()，绝不修改全局）。
func WithLogger(l *slog.Logger) Option {
	return func(r *Registrar) {
		if l != nil {
			r.log = l
		}
	}
}

// Registrar 是 Unit，同时提供 Deregister 供摘流阶段显式调用。
type Registrar struct {
	backend Backend
	inst    Instance
	log     *slog.Logger

	hbInterval time.Duration
	hbTimeout  time.Duration
	hbFatal    bool

	stopHB     chan struct{}
	stopHBOnce sync.Once

	mu         sync.Mutex
	regAttempt bool // 已开始过 Register 尝试（注销幂等的判断依据）
	deregStart bool // 注销流程已开始（心跳立即停止）
	deregDone  chan struct{}
	deregErr   error
}

// NewRegistrar 创建注册器。inst.Addr 直接给定（建议在装配前提前 net.Listen 拿到 ln.Addr()）。
// 选项非法（如心跳间隔/超时为负）时返回错误。
func NewRegistrar(backend Backend, inst Instance, opts ...Option) (*Registrar, error) {
	r := &Registrar{
		backend:   backend,
		inst:      inst,
		log:       slog.Default(),
		hbTimeout: 5 * time.Second,
		stopHB:    make(chan struct{}),
		deregDone: make(chan struct{}),
	}
	for _, fn := range opts {
		if fn != nil {
			fn(r)
		}
	}
	if r.hbTimeout < 0 {
		return nil, fmt.Errorf("registry: heartbeat timeout must not be negative, got %s", r.hbTimeout)
	}
	if r.hbInterval < 0 {
		return nil, fmt.Errorf("registry: heartbeat interval must not be negative, got %s", r.hbInterval)
	}
	return r, nil
}

// Run 同步注册实例并开始心跳循环，阻塞至 ctx 取消或摘流注销。
// 若注册失败或配置了心跳致命错误，Run 返回非 nil error（触发全应用关停）。
// ctx 取消时 Run 返回 nil；注销动作交给 Shutdown / Deregister。
func (r *Registrar) Run(ctx context.Context) error {
	if r.backend == nil {
		return errors.New("registry: backend is required")
	}
	if err := r.inst.Validate(); err != nil {
		return err
	}

	r.mu.Lock()
	r.regAttempt = true
	r.mu.Unlock()

	if err := r.backend.Register(ctx, r.inst); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("registry: register %q: %w", r.inst.Name, err)
	}

	var hbC <-chan time.Time
	var ticker *time.Ticker
	if r.hbInterval > 0 {
		ticker = time.NewTicker(r.hbInterval)
		hbC = ticker.C
		defer ticker.Stop()
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-r.stopHB:
			// 摘流注销已开始：立即停止续期心跳，避免"刚注销又被心跳刷活"。
			<-ctx.Done()
			return nil
		case <-hbC:
			hctx, cancel := context.WithTimeout(ctx, r.hbTimeout)
			err := r.backend.Heartbeat(hctx, r.inst)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				if r.hbFatal {
					return fmt.Errorf("registry: heartbeat %q: %w", r.inst.Name, err)
				}
				r.log.Warn("registry: heartbeat failed", "service", r.inst.Name, "err", err)
			}
		}
	}
}

// Shutdown 在 ctx 预算内注销实例（Unit 契约，幂等）。
func (r *Registrar) Shutdown(ctx context.Context) error {
	return r.Deregister(ctx)
}

// Deregister 注销实例（可直接作为 ignite.WithDrain(reg.Deregister) 的动作函数）。
//
// 幂等：第一次调用真正执行注销并通知心跳停止；后续并发或重复调用等待同一次结果。
// 若注销已开始但本次调用的 ctx 预算先耗尽，返回本次 ctx 的错误。
func (r *Registrar) Deregister(ctx context.Context) error {
	r.mu.Lock()
	if r.deregStart {
		done := r.deregDone
		r.mu.Unlock()
		select {
		case <-done:
			r.mu.Lock()
			err := r.deregErr
			r.mu.Unlock()
			return err
		case <-ctx.Done():
			return fmt.Errorf("registry: deregister: %w", ctx.Err())
		}
	}

	r.deregStart = true
	shouldCall := r.regAttempt
	done := r.deregDone
	r.mu.Unlock()

	r.stopHBOnce.Do(func() { close(r.stopHB) })

	var err error
	if shouldCall && r.backend != nil {
		if e := r.backend.Deregister(ctx, r.inst); e != nil {
			if ctx.Err() != nil {
				err = fmt.Errorf("registry: deregister: %w", ctx.Err())
			} else {
				err = fmt.Errorf("registry: deregister %q: %w", r.inst.Name, e)
			}
		}
	}

	r.mu.Lock()
	r.deregErr = err
	close(done)
	r.mu.Unlock()
	return err
}
