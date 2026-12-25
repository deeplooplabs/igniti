package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
)

const (
	contentTypeJSON    = "application/json; charset=utf-8"
	contentTypeProblem = "application/problem+json"
)

// Problem 是 RFC 9457（application/problem+json）形式的错误响应，同时实现 error，
// 可直接作为 handler 返回值交给 Handle / ErrorMapper 映射。
type Problem struct {
	Type     string `json:"type,omitempty"`
	Title    string `json:"title,omitempty"`
	Status   int    `json:"status"`
	Detail   string `json:"detail,omitempty"`
	Instance string `json:"instance,omitempty"`
}

// Error 实现 error。格式为 "<status> <title>: <detail>"（缺省部分省略）。
func (p *Problem) Error() string {
	if p == nil {
		return "<nil>"
	}
	title := p.Title
	if title == "" {
		title = http.StatusText(p.Status)
	}
	switch {
	case title != "" && p.Detail != "":
		return fmt.Sprintf("%d %s: %s", p.Status, title, p.Detail)
	case title != "":
		return fmt.Sprintf("%d %s", p.Status, title)
	case p.Detail != "":
		return fmt.Sprintf("%d: %s", p.Status, p.Detail)
	default:
		return fmt.Sprintf("http %d", p.Status)
	}
}

// Errorf 构造 *Problem：Status 取 status，Title 取 http.StatusText(status)，Detail 为格式化后的文本。
func Errorf(status int, format string, args ...any) *Problem {
	return &Problem{
		Status: status,
		Title:  http.StatusText(status),
		Detail: fmt.Sprintf(format, args...),
	}
}

// normalizeProblem 返回规范化副本：nil → 500；非法状态码 → 500；Title 为空时补 http.StatusText。
func normalizeProblem(p *Problem) Problem {
	if p == nil {
		return Problem{
			Status: http.StatusInternalServerError,
			Title:  http.StatusText(http.StatusInternalServerError),
		}
	}
	out := *p
	if out.Status < 100 || out.Status > 999 {
		out.Status = http.StatusInternalServerError
	}
	if out.Title == "" {
		out.Title = http.StatusText(out.Status)
	}
	return out
}

// writeProblem 把规范化后的 Problem 写成 application/problem+json 响应。
func writeProblem(w http.ResponseWriter, p *Problem) {
	np := normalizeProblem(p)
	body, err := json.Marshal(np)
	if err != nil {
		// Problem 只含基础类型，正常不可达；兜底仍返回 500。
		np = normalizeProblem(nil)
		body, _ = json.Marshal(np)
	}
	w.Header().Set("Content-Type", contentTypeProblem)
	w.WriteHeader(np.Status)
	_, _ = w.Write(append(body, '\n'))
}

// JSON 把 v 编码为 JSON 响应：先 Marshal 再写头，编码失败时不污染响应（返回 error，
// 交给 Handle 映射成 500）。成功时设置 Content-Type: application/json; charset=utf-8 并追加换行。
// status 必须在 100–999 之间，否则返回错误且不写响应。
func JSON(w http.ResponseWriter, status int, v any) error {
	if status < 100 || status > 999 {
		return fmt.Errorf("web: invalid HTTP status code %d", status)
	}
	body, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("web: encode JSON response: %w", err)
	}
	body = append(body, '\n')
	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		return fmt.Errorf("web: write JSON response: %w", err)
	}
	return nil
}

// Decode 把请求体 JSON 解码到 dst（必须是可写的非 nil 指针）。
//
// 契约：
//   - 严格模式：拒绝未知字段（DisallowUnknownFields）、拒绝多个 JSON 值、拒绝空请求体；
//   - 不检查 Content-Type，不设大小上限——需要限制请求体大小请套 MaxBody(n)；
//   - 客户端错误返回 *Problem（400 / 413），可直接 return 给 Handle；dst 本身非法（nil / 非指针）
//     属于调用方 bug，返回普通 error（默认映射为 500）；
//   - 错误详情包含 JSON 解析信息，不包含请求体原文。
func Decode(r *http.Request, dst any) error {
	if r == nil || r.Body == nil {
		return Errorf(http.StatusBadRequest, "request body is empty")
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return decodeError(err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return Errorf(http.StatusBadRequest, "invalid request body: multiple JSON values")
		}
		return decodeError(err)
	}
	return nil
}

func decodeError(err error) error {
	if errors.Is(err, io.EOF) {
		return Errorf(http.StatusBadRequest, "request body is empty")
	}
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		return Errorf(http.StatusRequestEntityTooLarge, "request body too large")
	}
	var invalid *json.InvalidUnmarshalError
	if errors.As(err, &invalid) {
		return fmt.Errorf("web: decode destination: %w", err)
	}
	return Errorf(http.StatusBadRequest, "invalid request body: %v", err)
}

// Handler 是返回 error 的 HTTP handler 形状；配合 Handle 使用，错误统一转为 Problem 响应。
type Handler func(w http.ResponseWriter, r *http.Request) error

// ErrorMapper 把 handler 返回的 error 映射为 *Problem。返回 nil 视为 500。
type ErrorMapper func(err error) *Problem

// DefaultErrorMapper 是 Handle 的默认映射：
//   - *Problem（可被 errors.As 找到）：原样使用；
//   - *http.MaxBytesError：413 "request body too large"；
//   - context.DeadlineExceeded：504 "request timed out"；
//   - 其他：500 通用 Problem，不泄漏内部错误信息（Handle 会把原始 error 写日志）。
func DefaultErrorMapper(err error) *Problem {
	if err == nil {
		return nil
	}
	var p *Problem
	if errors.As(err, &p) && p != nil {
		return p
	}
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		return Errorf(http.StatusRequestEntityTooLarge, "request body too large")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return Errorf(http.StatusGatewayTimeout, "request timed out")
	}
	return &Problem{
		Status: http.StatusInternalServerError,
		Title:  http.StatusText(http.StatusInternalServerError),
	}
}

// HandlerOption 配置 Handle。
type HandlerOption func(*handlerConfig)

type handlerConfig struct {
	mapper ErrorMapper
	logger *slog.Logger
}

// WithErrorMapper 替换错误映射器；传 nil 等价于 DefaultErrorMapper。
func WithErrorMapper(m ErrorMapper) HandlerOption {
	return func(c *handlerConfig) {
		if m == nil {
			c.mapper = DefaultErrorMapper
			return
		}
		c.mapper = m
	}
}

// WithHandlerLogger 设置 Handle 记录 5xx 原始错误的日志器；传 nil 时使用 slog.Default()。
func WithHandlerLogger(l *slog.Logger) HandlerOption {
	return func(c *handlerConfig) {
		if l == nil {
			c.logger = slog.Default()
			return
		}
		c.logger = l
	}
}

// Handle 把返回 error 的 Handler 适配为 http.Handler：
//   - fn 返回 nil：不做任何额外动作；
//   - fn 返回 error：经 ErrorMapper 映射为 Problem 写出（Content-Type: application/problem+json）；
//     映射为 5xx 时把原始 error 写入日志（非 5xx 不记）；
//   - 若 fn 已经写出响应头/响应体后才返回 error：不再改写响应，5xx 仍记日志。
//
// 默认使用 DefaultErrorMapper 与 slog.Default()，可用 WithErrorMapper / WithHandlerLogger 覆盖。
func Handle(fn Handler, opts ...HandlerOption) http.Handler {
	if fn == nil {
		fn = func(http.ResponseWriter, *http.Request) error {
			return errors.New("web: nil Handler")
		}
	}
	cfg := handlerConfig{mapper: DefaultErrorMapper, logger: slog.Default()}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.mapper == nil {
		cfg.mapper = DefaultErrorMapper
	}
	if cfg.logger == nil {
		cfg.logger = slog.Default()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rw := &responseWriter{ResponseWriter: w}
		err := fn(rw, r)
		if err == nil {
			return
		}
		np := normalizeProblem(cfg.mapper(err))
		if np.Status >= 500 {
			attrs := []slog.Attr{
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", np.Status),
				slog.Any("error", err),
			}
			attrs = appendRequestIDAttr(attrs, r.Context())
			cfg.logger.LogAttrs(r.Context(), slog.LevelError, "web: handler failed", attrs...)
		}
		if rw.wrote {
			return
		}
		writeProblem(rw, &np)
	})
}
