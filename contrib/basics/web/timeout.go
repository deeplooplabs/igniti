package web

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"runtime/debug"
	"sync"
	"time"
)

// timeoutPanic 是 handler goroutine 捕获的 panic：值与在 recover 处采集的堆栈一起送达。
type timeoutPanic struct {
	value any
	stack []byte
}

// Timeout 返回请求超时中间件：给下游 ctx 加 d 的超时，并保证在 d 内一定写出响应。
//
//   - 正常完成：把 handler 缓冲的响应原样写给客户端（状态码、响应头、响应体）；
//   - 超时（或请求 ctx 被取消）：ctx 取消，立即写 503 Service Unavailable 的 Problem JSON；
//     超时路径选定后，handler 对 ResponseWriter 的写操作返回 http.ErrHandlerTimeout 且被丢弃
//     （恰好在超时边界上与 ctx 取消同时发生的写可能仍落入被丢弃的缓冲区）；
//   - d <= 0 时返回透传中间件（不设超时）；
//   - handler 必须响应 ctx 取消：Go 无法强杀 goroutine，不响应取消的 handler 会在后台泄漏到它自己返回。
//
// 与 http.TimeoutHandler 一样，本中间件缓冲整个响应直到 handler 返回，因此不支持 Flusher / Hijacker；
// 流式（SSE）、WebSocket、大文件下载路由不要套 Timeout（把 Timeout 套在具体路由上，而不是全局）。
//
// handler 内的 panic 分两种归宿：
//   - 超时分支尚未选定：被捕回本 goroutine 重新 panic，交给外层 Recover / net/http 处理；
//   - 超时（或取消）分支已选定后才到的 panic：响应已写出、无法再改写，由收尾 goroutine 用
//     slog.Default() 记一条带堆栈的 Error 日志；handler goroutine 返回（done 关闭）后收尾即结束，
//     不泄漏 goroutine。
func Timeout(d time.Duration) Middleware {
	if d <= 0 {
		return func(next http.Handler) http.Handler { return next }
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()
			r = r.WithContext(ctx)

			tw := &timeoutWriter{h: make(http.Header)}
			done := make(chan struct{})
			panicCh := make(chan timeoutPanic, 1)
			go func() {
				defer func() {
					if p := recover(); p != nil {
						panicCh <- timeoutPanic{value: p, stack: debug.Stack()}
					}
				}()
				next.ServeHTTP(tw, r)
				close(done)
			}()

			select {
			case p := <-panicCh:
				panic(p.value)
			case <-done:
				tw.mu.Lock()
				defer tw.mu.Unlock()
				maps.Copy(w.Header(), tw.h)
				code := tw.code
				if !tw.wroteHeader {
					code = http.StatusOK
				}
				w.WriteHeader(code)
				if tw.wbuf.Len() > 0 {
					_, _ = w.Write(tw.wbuf.Bytes())
				}
			case <-ctx.Done():
				tw.mu.Lock()
				tw.err = http.ErrHandlerTimeout
				tw.mu.Unlock()

				p := &Problem{
					Status: http.StatusServiceUnavailable,
					Title:  http.StatusText(http.StatusServiceUnavailable),
				}
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					p.Detail = fmt.Sprintf("request timed out after %s", d)
				} else {
					p.Detail = "request canceled"
				}
				writeProblem(w, p)

				// 超时分支已选定：handler goroutine 稍后 panic 时 panicCh 已无人接收，
				// 由收尾 goroutine 兜底——收到 panic 记 Error 日志（带 recover 处采集的堆栈），
				// 收到 done（handler 正常返回）即结束，保证不泄漏 goroutine。
				// method / path 先取值：收尾 goroutine 启动时本 handler 即将返回，不再持有 r。
				method, path := r.Method, r.URL.Path
				go func() {
					select {
					case tp := <-panicCh:
						slog.Default().LogAttrs(context.Background(), slog.LevelError,
							"web: panic after timeout",
							slog.String("method", method),
							slog.String("path", path),
							slog.String("panic", fmt.Sprint(tp.value)),
							slog.String("stack", string(tp.stack)),
						)
					case <-done:
					}
				}()
			}
		})
	}
}

// timeoutWriter 把 handler 的响应缓冲在内存里，直到 handler 返回才写给真正的 ResponseWriter；
// 超时后置 err，后续写入返回 http.ErrHandlerTimeout。
type timeoutWriter struct {
	h http.Header

	mu          sync.Mutex
	wbuf        bytes.Buffer
	code        int
	wroteHeader bool
	err         error
}

func (tw *timeoutWriter) Header() http.Header { return tw.h }

func (tw *timeoutWriter) WriteHeader(code int) {
	if code < 100 || code > 999 {
		panic(fmt.Sprintf("web: invalid WriteHeader code %d", code))
	}
	tw.mu.Lock()
	defer tw.mu.Unlock()
	if tw.err != nil || tw.wroteHeader {
		return
	}
	tw.wroteHeader = true
	tw.code = code
}

func (tw *timeoutWriter) Write(p []byte) (int, error) {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	if tw.err != nil {
		return 0, tw.err
	}
	if !tw.wroteHeader {
		tw.wroteHeader = true
		tw.code = http.StatusOK
	}
	return tw.wbuf.Write(p)
}
