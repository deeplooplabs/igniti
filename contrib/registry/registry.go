// Package registry 提供服务注册、发现与监听器（Registrar 本身是一个 Unit），
// 以及客户端解析栈（Resolver：watch 会话缓存 + stale max-age + 轮询兜底）
// 与负载均衡 Picker（Random / RoundRobin / Rendezvous HRW）。
//
// 与 lynx 的区别：
//   - 显式契约，不做接口断言自动报名（不会自动挂 OnDrain、不会自动进健康检查）。
//     要在摘流阶段摘流（注销服务），在装配点显式写：igniti.WithDrain(reg.Deregister)。
//   - Instance.Addr 是构造时给定的字符串：配合"提前 net.Listen"，端口在 Run 之前就确定，
//     不需要 Ready 接口、AdvertiseAddr，也不需要 50ms 轮询等待端点。Addr 保留为主端点；
//     额外的协议化端点挂在 Instance.Endpoints。
//   - Registrar.Run 的 ctx 取消只停止心跳循环；真正的注销动作由 Shutdown / Deregister 执行，
//     预算来自 Shutdown 的 ctx（不是已取消的 Run ctx）。
package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// ErrClosed 表示 Watcher 已被关闭。
var ErrClosed = errors.New("registry: watcher closed")

// ErrBadName 表示服务名为空或非法。
var ErrBadName = errors.New("registry: empty or invalid service name")

// ErrNotRegistered 表示实例尚未成功注册或已注销。由后端实现按需返回
// （如对未注册实例的心跳/注销）；Backend 契约要求的「Deregister 不存在的
// ID 视为成功」的幂等语义不受影响——是否区分「未注册」由实现的业务语义决定。
var ErrNotRegistered = errors.New("registry: instance not registered")

// ErrNoInstance 表示过滤后没有可用实例：空列表上的 Pick、Get/GetAll 过滤
// 后为空、快照超过 stale 上限被丢弃，以及 EndpointOf 无匹配协议端点。
var ErrNoInstance = errors.New("registry: no healthy instance")

// Protocol 是 Endpoint 的应用层协议常量。未知值按 opaque 处理，不拒绝。
const (
	ProtocolHTTP  = "http"
	ProtocolHTTPS = "https"
	ProtocolGRPC  = "grpc"
)

// Endpoint 是一条可拨号地址：应用层协议 + host:port。
type Endpoint struct {
	Protocol string // http / https / grpc；未知值按 opaque 处理
	Addr     string // host:port 形式
}

// Instance 是一个服务实例：主端点 Addr（host:port）加可选的协议化端点列表。
// Endpoints 与 Addr 的关系是「附加而非覆盖」：Addr 是实例的主地址（Registrar
// 契约不变），Endpoints 描述同一实例按协议区分的可拨号端点；两者无隐式回退
// （见 EndpointOf）。
type Instance struct {
	ID        string
	Name      string
	Addr      string            // 主端点，host:port 形式
	Endpoints []Endpoint        // 协议化端点；可为空（仅主端点）
	Status    Status            // 健康状态；供 Filter/MatchFilter 消费，注册方应显式设置（如 StatusPassing）
	Metadata  map[string]string // 自由元数据；后端快照须深拷贝隔离
}

// Validate 校验实例必填字段：Name 与 ID 必填；Addr 与 Endpoints 至少其一非空
// （Validate 放宽：仅挂协议化端点、无主端点的实例同样合法；Addr 仍必填的
// 场景由调用方语义保持）。
func (i Instance) Validate() error {
	if i.Name == "" {
		return errors.New("registry: instance name is required")
	}
	if i.ID == "" {
		return errors.New("registry: instance id is required")
	}
	if i.Addr == "" && len(i.Endpoints) == 0 {
		return errors.New("registry: instance addr or endpoints is required")
	}
	return nil
}

// Status 是实例的健康状态。
type Status int

// Status 枚举：Unknown 为零值，Passing 为健康。
const (
	StatusUnknown Status = iota
	StatusPassing
	StatusWarning
	StatusCritical
	// 不定义 draining 态：排水时直接 Deregister（目录删除），客户端不会看到
	// 「正在排水」的中间态。若以后要先改状态再删，另开 PR。
)

// statusNames 是 Status 枚举到小写字符串的映射（String 与 MarshalJSON 共用）。
var statusNames = [...]string{
	StatusUnknown:  "unknown",
	StatusPassing:  "passing",
	StatusWarning:  "warning",
	StatusCritical: "critical",
}

// String 返回 Status 的小写字符串形式（unknown/passing/warning/critical），
// 未知枚举值（手工构造的越界值，含负数）返回带数值的形式，便于日志定位。
func (s Status) String() string {
	// 边界两头都要防：负数下标与超上界一样会让数组访问越界 panic。
	if s >= 0 && int(s) < len(statusNames) && statusNames[s] != "" {
		return statusNames[s]
	}
	return fmt.Sprintf("status(%d)", int(s))
}

// MarshalJSON 把 Status 序列化为小写字符串（"passing" 等），调试端点与
// JSON 消费方可读。越界值（含负数）同样走 String 的带数值形式，不 panic。
func (s Status) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.String())
}

// UnmarshalJSON 是 MarshalJSON 的对侧：接受小写字符串（本版本序列化形态）
// 与 JSON 数字（历史形态，向后兼容）。越界数字、未知字符串与非
// number/string 形态返回错误；JSON null 按惯例为 no-op。
func (s *Status) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	var n int
	if err := json.Unmarshal(data, &n); err == nil {
		if n < 0 || n >= len(statusNames) {
			return fmt.Errorf("registry: status value %d out of range", n)
		}
		*s = Status(n)
		return nil
	}
	var name string
	if err := json.Unmarshal(data, &name); err != nil {
		return fmt.Errorf("registry: status must be number or string, got %s", data)
	}
	for i, want := range statusNames {
		if name == want {
			*s = Status(i)
			return nil
		}
	}
	return fmt.Errorf("registry: unknown status %q", name)
}

// Filter 是 Resolver.Get/GetAll/Subscribe 的可选过滤。零值即安全默认
// （只返回 Passing）：不用 Passing bool，避免零值踩坑。
type Filter struct {
	Protocol         string // 只保留含该协议 Endpoint 的实例；空 = 不过滤协议
	IncludeUnhealthy bool   // 零值 false：丢掉非 StatusPassing 的实例
}

// MatchFilter 应用 Filter 的匹配语义，是 Resolver 读路径/订阅路径与各后端
// 消费方的唯一实现：默认只保留 StatusPassing（Status 为零值 Unknown 的实例
// 同样被默认过滤丢弃——注册方应显式设置 Status，或使用 IncludeUnhealthy）；
// Protocol 要求实例至少有一条该协议 Endpoint。
func MatchFilter(f Filter, i Instance) bool {
	if !f.IncludeUnhealthy && i.Status != StatusPassing {
		return false
	}
	if f.Protocol != "" {
		found := false
		for _, ep := range i.Endpoints {
			if ep.Protocol == f.Protocol {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// filterInstances 返回符合 Filter 的新切片（始终新建，订阅推送与缓存
// 快照隔离；Instance 内部切片仍按只读契约共享）。
func filterInstances(f Filter, insts []Instance) []Instance {
	out := make([]Instance, 0, len(insts))
	for _, inst := range insts {
		if MatchFilter(f, inst) {
			out = append(out, inst)
		}
	}
	return out
}

// EndpointOf 在已选 Instance 上按协议取端点：稳定顺序（切片下标）下第一条
// Protocol 匹配的 Endpoint。protocol 空则取 Endpoints[0]。Endpoints 中无匹配
// （含未挂任何 Endpoint）返回 ErrNoInstance——不回退 Instance.Addr（显式优于
// 隐式：主端点能否充当某协议的端点由调用方决定，本函数不做隐式转换）。
func EndpointOf(inst Instance, protocol string) (Endpoint, error) {
	if protocol == "" {
		if len(inst.Endpoints) == 0 {
			return Endpoint{}, ErrNoInstance
		}
		return inst.Endpoints[0], nil
	}
	for _, ep := range inst.Endpoints {
		if ep.Protocol == protocol {
			return ep, nil
		}
	}
	return Endpoint{}, ErrNoInstance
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

// Deregister 注销实例（可直接作为 igniti.WithDrain(reg.Deregister) 的动作函数）。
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
