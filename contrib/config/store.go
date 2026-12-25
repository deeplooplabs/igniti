package config

import (
	"sync"
	"sync/atomic"
)

// Store 持有一份不可变快照，可原子替换。
//
// 规则（详见 docs/CONFIG.md）：
//   - Get 返回不可变快照；一次请求/任务只取一次，避免新旧混合态。
//   - pull 优先：Get 永远最新；OnChange 只用于"必须立即反应"的场景。
//   - 校验在替换前（由 WatchUnit 的 validate 负责），绝不半途生效。
type Store[T any] struct {
	v       atomic.Pointer[T]
	version atomic.Uint64

	mu   sync.Mutex
	subs []func(old, new T)
}

// NewStore 返回一个持有 initial 快照的 Store。
func NewStore[T any](initial T) *Store[T] {
	s := &Store[T]{}
	s.v.Store(&initial)
	return s
}

// Get 返回当前快照（不可变）。
func (s *Store[T]) Get() T { return *s.v.Load() }

// Set 原子替换快照，并同步通知订阅者。
func (s *Store[T]) Set(next T) {
	old := *s.v.Load()
	s.v.Store(&next)
	s.version.Add(1)
	s.notify(old, next)
}

// OnChange 显式订阅快照变更，返回取消函数。
// 订阅者不得阻塞、不得 panic（Store 不做隔离）。
func (s *Store[T]) OnChange(fn func(old, new T)) func() {
	if fn == nil {
		return func() {}
	}
	s.mu.Lock()
	idx := len(s.subs)
	s.subs = append(s.subs, fn)
	s.mu.Unlock()

	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if idx < len(s.subs) {
			s.subs[idx] = nil
		}
	}
}

// Version 返回变更计数，便于日志与指标。
func (s *Store[T]) Version() uint64 { return s.version.Load() }

func (s *Store[T]) notify(old, new T) {
	s.mu.Lock()
	subs := make([]func(T, T), 0, len(s.subs))
	for _, fn := range s.subs {
		if fn != nil {
			subs = append(subs, fn)
		}
	}
	s.mu.Unlock()

	for _, fn := range subs {
		fn(old, new)
	}
}
