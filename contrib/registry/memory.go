package registry

import (
	"context"
	"maps"
	"sync"
)

// Memory 是进程内的 Backend + Discovery 实现，用于测试、本地开发和单进程演示。
// 它不跨进程共享状态，也不做 TTL 过期（Heartbeat 为 no-op）。
//
// 实例按注册值原生存储（含多条 Endpoints 与 Status，不经任何 JSON 编码）；
// 供 Resolver/MatchFilter 消费的场景应显式设置 Status（如 StatusPassing），
// 否则默认 Filter（只保留 Passing）会将其过滤掉。
type Memory struct {
	mu        sync.RWMutex
	instances map[string]map[string]Instance // service -> id -> instance
	subs      map[string]map[*memWatcher]struct{}
}

// NewMemory 创建空的内存注册/发现后端。
func NewMemory() *Memory {
	return &Memory{
		instances: make(map[string]map[string]Instance),
		subs:      make(map[string]map[*memWatcher]struct{}),
	}
}

var _ Backend = (*Memory)(nil)
var _ Discovery = (*Memory)(nil)

// Register 注册或覆盖实例。
func (m *Memory) Register(ctx context.Context, inst Instance) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := inst.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	if m.instances[inst.Name] == nil {
		m.instances[inst.Name] = make(map[string]Instance)
	}
	m.instances[inst.Name][inst.ID] = cloneInstance(inst)
	m.notifyLocked(inst.Name)
	m.mu.Unlock()
	return nil
}

// Heartbeat 内存实现中无 TTL，空操作（检查 ctx 是否已取消）。
func (m *Memory) Heartbeat(ctx context.Context, inst Instance) error {
	return ctx.Err()
}

// Deregister 注销实例（不存在时幂等成功）。
func (m *Memory) Deregister(ctx context.Context, inst Instance) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if byID, ok := m.instances[inst.Name]; ok {
		delete(byID, inst.ID)
		if len(byID) == 0 {
			delete(m.instances, inst.Name)
		}
		m.notifyLocked(inst.Name)
	}
	m.mu.Unlock()
	return nil
}

// List 返回当前实例快照（深拷贝，修改返回值不影响后端内部状态）。
func (m *Memory) List(ctx context.Context, service string) ([]Instance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.snapshotLocked(service), nil
}

// Watch 创建 watcher：第一次 Next 立即返回当前快照，之后每次变更返回最新快照。
func (m *Memory) Watch(ctx context.Context, service string) (Watcher, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w := &memWatcher{
		m:       m,
		service: service,
		notify:  make(chan struct{}, 1),
		closed:  make(chan struct{}),
	}
	w.notify <- struct{}{} // 初始快照信号
	m.mu.Lock()
	if m.subs[service] == nil {
		m.subs[service] = make(map[*memWatcher]struct{})
	}
	m.subs[service][w] = struct{}{}
	m.mu.Unlock()
	return w, nil
}

func (m *Memory) snapshotLocked(service string) []Instance {
	byID := m.instances[service]
	out := make([]Instance, 0, len(byID))
	for _, inst := range byID {
		out = append(out, cloneInstance(inst))
	}
	return out
}

// 非阻塞合并信号：缓冲区为 1，已有未读信号时无需再发 —— 读端醒来总会拉最新全量快照。
func (m *Memory) notifyLocked(service string) {
	for w := range m.subs[service] {
		select {
		case w.notify <- struct{}{}:
		default:
		}
	}
}

type memWatcher struct {
	m       *Memory
	service string
	notify  chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func (w *memWatcher) Next(ctx context.Context) ([]Instance, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.closed:
		return nil, ErrClosed
	case <-w.notify:
	}
	// 若关闭与变更同时到达，优先报告已关闭，避免调用方在 Close 后仍处理业务更新
	select {
	case <-w.closed:
		return nil, ErrClosed
	default:
	}
	return w.m.List(ctx, w.service)
}

func (w *memWatcher) Close() error {
	w.once.Do(func() {
		w.m.mu.Lock()
		if set, ok := w.m.subs[w.service]; ok {
			delete(set, w)
			if len(set) == 0 {
				delete(w.m.subs, w.service)
			}
		}
		w.m.mu.Unlock()
		close(w.closed) // 只关 closed，不动 notify：发送方永远不碰 closed，无 send-on-closed 风险
	})
	return nil
}

// cloneInstance 深拷贝 Endpoints 与 Metadata，保证快照不被调用方篡改。
// Endpoint 只含字符串字段，切片浅拷贝即为深拷贝。
func cloneInstance(inst Instance) Instance {
	out := inst
	out.Endpoints = append([]Endpoint(nil), inst.Endpoints...)
	if inst.Metadata != nil {
		out.Metadata = maps.Clone(inst.Metadata)
	}
	return out
}
