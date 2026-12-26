package log

import (
	"context"
	"io"
	"log/slog"
)

// Flushable 是日志输出端的显式刷出能力（如 *bufio.Writer 的 Flush、*os.File 的 Sync）。
// 与 slog.Handler 解耦：NewHandler 根据 handler / Writer 能力适配，不支持时退化为 no-op。
type Flushable interface {
	Flush() error
}

// Closer 把 Flushable 适配为结构化的 igniti.Closer（Close(context.Context) error），
// 本包无需 import 核心 igniti。典型用法：
//
//	igniti.WithClosers(ignitilog.Closer{F: flush})
//
// 在全部 unit 停止后按 LIFO 刷出日志。F 为 nil 时 Close 为 no-op 返回 nil；
// Close 忽略 ctx（Flush 无取消语义，仅返回底层 Flush 的错误）。
type Closer struct {
	F Flushable
}

// Close 实现结构化的 igniti.Closer 契约。
func (c Closer) Close(context.Context) error {
	if c.F == nil {
		return nil
	}
	return c.F.Flush()
}

// 编译期保证 Closer 结构化满足 igniti.Closer。
var _ interface {
	Close(ctx context.Context) error
} = Closer{}

type flushFunc func() error

func (f flushFunc) Flush() error { return f() }

type noopFlushable struct{}

func (noopFlushable) Flush() error { return nil }

// newFlushable 按 NewHandler 文档中的优先级选取 Flushable，恒返回非 nil。
func newFlushable(h slog.Handler, w io.Writer) Flushable {
	if f, ok := h.(Flushable); ok {
		return f
	}
	return flushableWriter(w)
}

func flushableWriter(w io.Writer) Flushable {
	switch v := w.(type) {
	case Flushable:
		return v
	case interface{ Sync() error }:
		return flushFunc(v.Sync)
	case interface{ Flush() }:
		return flushFunc(func() error {
			v.Flush()
			return nil
		})
	default:
		return noopFlushable{}
	}
}
