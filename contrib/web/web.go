// Package web 提供基于标准库 net/http 的 HTTP 日常件：中间件链、JSON 请求/响应与
// RFC 9457 错误响应、统一错误映射、带安全默认值的 *http.Server，以及健康探针挂载。
//
// 设计约束与核心一致：
//   - 一切建立在标准库形状上：Middleware 就是 func(http.Handler) http.Handler，
//     Handle 的产物仍是 http.Handler，可与 chi、otelhttp、promhttp 等任何 net/http 生态直接混用；
//   - 不造路由器、不做反射绑定、不做接口断言自动注册；路由用 http.ServeMux（Go 1.22+ pattern）
//     或你选的任何 net/http 兼容路由器；
//   - logger 为 nil 时退回 slog.Default()（本包从不调用 slog.SetDefault）；
//   - 目前零第三方依赖，只依赖核心的 igniti.Health 与 contrib/builtin/health（仅 MountHealth 用到）；
//     本包独立成 module contrib/web，是为了给后续会引入的 web 相关依赖留出边界，不牵动 contrib/builtin。
//
// 推荐中间件顺序（Chain 的第一个参数是最外层、最先执行）：
//
//	h := web.Chain(mux,
//		web.RequestID(),
//		web.AccessLog(logger),
//		web.Recover(logger),
//		web.MaxBody(1<<20),
//		web.Timeout(10*time.Second),
//	)
//
// 流式/SSE/WebSocket 场景请不要套 Timeout：它同 http.TimeoutHandler 一样缓冲整个响应，
// 不支持 Flusher / Hijacker。
package web

import "net/http"

// Middleware 是标准 net/http 中间件形状：接收下一个 handler，返回包装后的 handler。
// 与 net/http 生态的 func(http.Handler) http.Handler 互相赋值兼容。
type Middleware func(http.Handler) http.Handler

// Chain 把 mws 依次套在 h 外面：Chain(h, A, B) 等价于 A(B(h))，A 是最外层、最先执行。
// nil 中间件会被跳过；h 为 nil 时使用 http.NotFoundHandler()，不会落回 http.DefaultServeMux。
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	if h == nil {
		h = http.NotFoundHandler()
	}
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i] == nil {
			continue
		}
		h = mws[i](h)
	}
	return h
}
