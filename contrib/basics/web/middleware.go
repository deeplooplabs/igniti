package web

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"sync/atomic"
	"time"
)

const (
	requestIDHeader = "X-Request-Id"
	maxRequestIDLen = 128
)

type requestIDKey struct{}

var fallbackRequestID atomic.Uint64

// RequestID 返回注入请求 ID 的中间件。
//
// 传入的 X-Request-Id 若为非空、不超过 128 字节的可打印 ASCII（0x21–0x7E）则沿用；
// 否则自动生成 32 位十六进制随机串（16 字节 crypto/rand）。最终 ID 写入请求 context
// （用 RequestIDFromContext 读取）并回写到响应头 X-Request-Id。
func RequestID() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get(requestIDHeader)
			if !validRequestID(id) {
				id = generateRequestID()
			}
			w.Header().Set(requestIDHeader, id)
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id)))
		})
	}
}

// RequestIDFromContext 返回 RequestID 中间件写入请求 context 的 ID；不存在时返回空串。
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

func validRequestID(id string) bool {
	if id == "" || len(id) > maxRequestIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

func generateRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%x%x", time.Now().UnixNano(), fallbackRequestID.Add(1))
}

func appendRequestIDAttr(attrs []slog.Attr, ctx context.Context) []slog.Attr {
	if id := RequestIDFromContext(ctx); id != "" {
		attrs = append(attrs, slog.String("request_id", id))
	}
	return attrs
}

// AccessLog 返回访问日志中间件：请求完成后按 method / path / status / bytes / duration 记录一条日志，
// 5xx 记 Error 级别，其余记 Info 级别；请求 context 里有 RequestID 时附带 request_id 字段。
// logger 为 nil 时使用 slog.Default()（本包从不调用 slog.SetDefault）。
//
// 需要把 RequestID 套在 AccessLog 外层，AccessLog 才能读到 request_id。
func AccessLog(logger *slog.Logger) Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rw := &responseWriter{ResponseWriter: w}
			next.ServeHTTP(rw, r)

			status := rw.status
			if !rw.wrote {
				status = http.StatusOK // 与 net/http 一致：handler 什么也没写时实际返回 200 空响应
			}
			level := slog.LevelInfo
			if status >= 500 {
				level = slog.LevelError
			}
			attrs := []slog.Attr{
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", status),
				slog.Int64("bytes", rw.bytes),
				slog.Duration("duration", time.Since(start)),
			}
			attrs = appendRequestIDAttr(attrs, r.Context())
			logger.LogAttrs(r.Context(), level, "web: request", attrs...)
		})
	}
}

// Recover 返回 panic 恢复中间件：
//
//   - handler panic 时记录带堆栈的 Error 日志（method / path / panic / stack，若有 request_id 则附带）；
//   - 响应头尚未写出时返回 500 Problem JSON；
//   - 响应已开始写出时无法再改状态码，记完日志后以 http.ErrAbortHandler 重新 panic，
//     让 net/http 中止连接（避免客户端把截断响应误当成完整响应）；
//   - panic 值本身就是 http.ErrAbortHandler 时原样重新 panic，不记录（与 net/http 语义一致）。
//
// logger 为 nil 时使用 slog.Default()。
func Recover(logger *slog.Logger) Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rw := &responseWriter{ResponseWriter: w}
			defer func() {
				p := recover()
				if p == nil {
					return
				}
				if p == http.ErrAbortHandler {
					panic(p)
				}
				attrs := []slog.Attr{
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.String("panic", fmt.Sprint(p)),
					slog.String("stack", string(debug.Stack())),
				}
				attrs = appendRequestIDAttr(attrs, r.Context())
				logger.LogAttrs(r.Context(), slog.LevelError, "web: panic recovered", attrs...)
				if rw.wrote {
					panic(http.ErrAbortHandler)
				}
				writeProblem(rw, &Problem{
					Status: http.StatusInternalServerError,
					Title:  http.StatusText(http.StatusInternalServerError),
				})
			}()
			next.ServeHTTP(rw, r)
		})
	}
}

// MaxBody 限制请求体最多读取 n 字节（http.MaxBytesReader）：
// 超出后 handler 读取请求体返回 *http.MaxBytesError，Decode 与 DefaultErrorMapper 都会映射为 413 Problem。
// n >= 0 生效（0 表示不允许任何请求体内容）；n < 0 时返回透传中间件。
func MaxBody(n int64) Middleware {
	if n < 0 {
		return func(next http.Handler) http.Handler { return next }
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Body != nil {
				r.Body = http.MaxBytesReader(w, r.Body, n)
			}
			next.ServeHTTP(w, r)
		})
	}
}

// responseWriter 记录状态码与响应字节数，并把可选接口（Flusher / Hijacker / Unwrap）透传给底层。
type responseWriter struct {
	http.ResponseWriter
	status int
	bytes  int64
	wrote  bool
}

func (rw *responseWriter) Unwrap() http.ResponseWriter { return rw.ResponseWriter }

func (rw *responseWriter) WriteHeader(code int) {
	rw.ResponseWriter.WriteHeader(code) // 非法状态码由底层 panic，未真正写出时不标记 wrote
	if !rw.wrote {
		rw.wrote = true
		rw.status = code
	}
}

func (rw *responseWriter) Write(p []byte) (int, error) {
	if !rw.wrote {
		rw.wrote = true
		rw.status = http.StatusOK
	}
	n, err := rw.ResponseWriter.Write(p)
	rw.bytes += int64(n)
	return n, err
}

// FlushError 让 http.ResponseController 能正确感知底层是否支持 Flush；成功后记 200（与 net/http 一致，
// 刷新未写头的响应会先发出 200）。
func (rw *responseWriter) FlushError() error {
	err := http.NewResponseController(rw.ResponseWriter).Flush()
	if err == nil && !rw.wrote {
		rw.wrote = true
		rw.status = http.StatusOK
	}
	return err
}

func (rw *responseWriter) Flush() { _ = rw.FlushError() }

func (rw *responseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := rw.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	conn, buf, err := h.Hijack()
	if err == nil {
		rw.wrote = true // 连接已被接管，后续错误路径不应再尝试写 Problem
	}
	return conn, buf, err
}
