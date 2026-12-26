package ignite

import "context"

// Closer 是被动资源：只有关闭语义。
//
// 通过 WithClosers 注册，在所有 unit 都停止之后按注册逆序（LIFO）关闭，
// 每个 Close 拿到该阶段的剩余预算。简单资源（DB pool、文件）直接用 defer 即可，
// 只有"必须在所有 unit 之后关闭"的资源（Publishers、Transport）才需要注册。
type Closer interface {
	Close(ctx context.Context) error
}

type closerFunc func(ctx context.Context) error

func (f closerFunc) Close(ctx context.Context) error { return f(ctx) }

// CloseFunc 把函数适配为 Closer。fn 为 nil 时返回 nil（WithClosers 会跳过）。
func CloseFunc(fn func(ctx context.Context) error) Closer {
	if fn == nil {
		return nil
	}
	return closerFunc(fn)
}
