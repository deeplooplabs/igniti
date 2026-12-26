package config

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Source 是配置来源抽象：阻塞监听，变更时把完整原文交给 apply。
// etcd / consul / k8s ConfigMap 各自实现这个接口。
type Source interface {
	Watch(ctx context.Context, apply func(raw []byte) error) error
}

// FileOption 配置 FileSource。
type FileOption func(*fileOptions)

type fileOptions struct {
	interval time.Duration
	onError  func(error)
	logger   *slog.Logger
}

// WithPollInterval 覆盖 mtime 轮询间隔（默认 1s）。
// 本选项没有"0 = 关闭"语义：0 或负数非法，NewFileSource 构造期返回错误。
func WithPollInterval(d time.Duration) FileOption {
	return func(o *fileOptions) { o.interval = d }
}

// WithOnError 设置错误回调：读取、解析或校验失败时，在始终记录的 Warn 日志之外另外回调，
// 监听不会中断。
func WithOnError(fn func(error)) FileOption {
	return func(o *fileOptions) { o.onError = fn }
}

// WithLogger 设置 Watch 记错误日志用的 logger。
// 未传或传 nil 时使用 slog.Default()（本包从不调用 slog.SetDefault）。
func WithLogger(l *slog.Logger) FileOption {
	return func(o *fileOptions) { o.logger = l }
}

// FileSource 通过 mtime 轮询监听本地文件变化（不引入 fsnotify）。
type FileSource struct {
	path string
	o    fileOptions
}

// NewFileSource 返回一个文件来源。
// path 为空、或轮询间隔非法（WithPollInterval 传入 <= 0）时返回错误。
func NewFileSource(path string, opts ...FileOption) (*FileSource, error) {
	s := &FileSource{path: path}
	s.o.interval = time.Second
	for _, fn := range opts {
		if fn != nil {
			fn(&s.o)
		}
	}
	if s.path == "" {
		return nil, errors.New("config: empty file path")
	}
	if s.o.interval <= 0 {
		return nil, fmt.Errorf("config: poll interval must be > 0, got %s", s.o.interval)
	}
	if s.o.logger == nil {
		s.o.logger = slog.Default()
	}
	return s, nil
}

// Watch 阻塞直到 ctx 取消。文件 mtime 变化时读取全文并交给 apply；
// 读取、解析或校验失败时始终记一条 Warn 日志；设置了 WithOnError 时另外回调，监听不中断
// （配置写错不该让 watcher 死掉）。
func (s *FileSource) Watch(ctx context.Context, apply func(raw []byte) error) error {
	if s.path == "" {
		// 构造期已拦截，这里保留防御性检查
		return errors.New("config: empty file path")
	}

	var last time.Time
	if st, err := os.Stat(s.path); err == nil {
		last = st.ModTime()
	}

	ticker := time.NewTicker(s.o.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			st, err := os.Stat(s.path)
			if err != nil {
				s.report(ctx, err)
				continue
			}
			if !st.ModTime().After(last) {
				continue
			}
			last = st.ModTime()

			raw, err := os.ReadFile(s.path)
			if err != nil {
				s.report(ctx, err)
				continue
			}
			if err := apply(raw); err != nil {
				s.report(ctx, err)
				continue
			}
		}
	}
}

// report 上报监听过程中的错误：始终记 Warn 日志；设置了 WithOnError 时另外回调。
func (s *FileSource) report(ctx context.Context, err error) {
	s.o.logger.WarnContext(ctx, "config: watch failed", "path", s.path, "err", err)
	if s.o.onError != nil {
		s.o.onError(err)
	}
}

// Watcher 把"监听来源 + 解码 + 校验 + 替换"包成一个 igniti.Unit。
type Watcher[T any] struct {
	store    *Store[T]
	src      Source
	decode   func([]byte) (T, error)
	validate func(T) error
}

// WatchUnit 返回一个满足 igniti.Unit 的配置监听单元。
//
// Run 阻塞监听来源，Shutdown 是 no-op（监听随 Run 的 ctx 取消而退出）。
// 校验失败时快照保持不变 —— 绝不半途生效。
func WatchUnit[T any](s *Store[T], src Source, decode func([]byte) (T, error), validate func(T) error) *Watcher[T] {
	return &Watcher[T]{store: s, src: src, decode: decode, validate: validate}
}

// Run 阻塞监听配置来源。
func (w *Watcher[T]) Run(ctx context.Context) error {
	if w.store == nil || w.src == nil || w.decode == nil {
		return errors.New("config: store, source and decoder are required")
	}
	return w.src.Watch(ctx, w.apply)
}

// Shutdown 是 no-op：监听在 Run 的 ctx 取消时退出。
func (w *Watcher[T]) Shutdown(ctx context.Context) error { return nil }

func (w *Watcher[T]) apply(raw []byte) error {
	next, err := w.decode(raw)
	if err != nil {
		return fmt.Errorf("config: decode: %w", err)
	}
	if w.validate != nil {
		if err := w.validate(next); err != nil {
			return fmt.Errorf("config: validate: %w", err)
		}
	}
	w.store.Set(next)
	return nil
}

// YAMLDecoder 返回把 YAML 原文解码为 T 的函数（未知键报错）。
func YAMLDecoder[T any]() func([]byte) (T, error) {
	return func(raw []byte) (T, error) {
		var v T
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true)
		if err := dec.Decode(&v); err != nil && !errors.Is(err, io.EOF) {
			return v, fmt.Errorf("config: parse yaml: %w", err)
		}
		return v, nil
	}
}
