package log

import (
	"context"
	"log/slog"
	"slices"
)

type attrsKey struct{}

func (attrsKey) String() string { return "igniti/contrib/builtin/log attrs" }

// WithAttrs 把请求级日志属性写入 ctx，供 NewAttrsHandler 注入该上下文范围内的每条日志。
//
// 语义：
//   - 同 key 以最新写入为准：跨调用时新批次覆盖旧值；同一批次内重复 key 只保留最后传入的值。
//   - 未覆盖的旧属性保持原有相对顺序，新批次中每个 key 的最后一次出现按原相对顺序追加在后。
//   - attrs 为空时原样返回 ctx（不分配、不改变 ctx 身份）。
//   - 只向 ctx 放请求级 []slog.Attr 数据，不存 logger 等应用级单例。
func WithAttrs(ctx context.Context, attrs ...slog.Attr) context.Context {
	if len(attrs) == 0 {
		return ctx
	}
	// 逆序遍历批次：同 key 只保留最后传入的（与跨调用"最新覆盖"方向一致），
	// 并以此 key 集合过滤 ctx 旧值；不批次内去重会让"最新为准"失效并产生重复键。
	seen := make(map[string]struct{}, len(attrs))
	deduped := make([]slog.Attr, 0, len(attrs))
	for i := len(attrs) - 1; i >= 0; i-- {
		if _, ok := seen[attrs[i].Key]; ok {
			continue
		}
		seen[attrs[i].Key] = struct{}{}
		deduped = append(deduped, attrs[i])
	}
	// 逆序收集后翻转，恢复非重复项的原始相对顺序。
	for i, j := 0, len(deduped)-1; i < j; i, j = i+1, j-1 {
		deduped[i], deduped[j] = deduped[j], deduped[i]
	}

	prev := attrsFrom(ctx)
	merged := make([]slog.Attr, 0, len(prev)+len(deduped))
	for _, a := range prev {
		if _, ok := seen[a.Key]; ok {
			continue
		}
		merged = append(merged, a)
	}
	merged = append(merged, deduped...)
	return context.WithValue(ctx, attrsKey{}, merged)
}

// AttrsFrom 返回 ctx 中存储的请求级日志属性（副本，修改返回值不影响 ctx）；
// 未设置时返回 nil。
func AttrsFrom(ctx context.Context) []slog.Attr {
	attrs := attrsFrom(ctx)
	if len(attrs) == 0 {
		return nil
	}
	return slices.Clone(attrs)
}

func attrsFrom(ctx context.Context) []slog.Attr {
	attrs, _ := ctx.Value(attrsKey{}).([]slog.Attr)
	return attrs
}

// attrsHandler 是 slog.Handler 装饰器：日志调用的 ctx 携带请求级属性
// （WithAttrs 写入）时，为记录追加这些属性。
type attrsHandler struct {
	next slog.Handler
}

// NewAttrsHandler 返回包装 h 的 slog.Handler：log 调用的 Context 携带请求级属性
// （WithAttrs 写入）时，自动为记录追加这些属性；没有属性时直接透传。
// h 为 nil 时返回 nil（不构造会在调用期 panic 的包装器）。
//
// WithAttrs / WithGroup 委托给被包装 handler 并保留本装饰器；按 slog 装饰器语义，
// 经 WithGroup 后的记录中注入的属性会落在当前 group 内。
// 本包不注入 OTel trace 字段（保持零第三方依赖）。
func NewAttrsHandler(h slog.Handler) slog.Handler {
	if h == nil {
		return nil
	}
	return attrsHandler{next: h}
}

func (h attrsHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h attrsHandler) Handle(ctx context.Context, r slog.Record) error {
	if attrs := attrsFrom(ctx); len(attrs) > 0 {
		r.AddAttrs(attrs...)
	}
	return h.next.Handle(ctx, r)
}

func (h attrsHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return attrsHandler{next: h.next.WithAttrs(attrs)}
}

func (h attrsHandler) WithGroup(name string) slog.Handler {
	return attrsHandler{next: h.next.WithGroup(name)}
}
