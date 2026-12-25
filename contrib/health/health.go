// Package health 提供 ignite.Health 的 HTTP 呈现层。
//
// 核心只管状态与检查（Add / State / Check），路径、响应体、状态码、超时策略
// 都在这里，因此可以独立演进；不用这个包也完全可以，自己读 h.State() 与
// h.Check(ctx) 就能接 gRPC health、Prometheus、Consul。
package health

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/deeplooplabs/ignite"
)

// DefaultCheckTimeout 是就绪探针执行检查项的默认预算。
const DefaultCheckTimeout = 2 * time.Second

// Option 配置就绪探针。
type Option func(*options)

type options struct {
	checkTimeout time.Duration
}

// WithCheckTimeout 覆盖检查项预算（默认 DefaultCheckTimeout）。
func WithCheckTimeout(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.checkTimeout = d
		}
	}
}

type statusResponse struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// LivenessHandler 返回存活探针：恒 200，只反映进程本身是否活着，
// 绝不调用业务检查项。
func LivenessHandler(h *ignite.Health) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		write(w, http.StatusOK, statusResponse{Status: "ok"})
	})
}

// ReadinessHandler 返回就绪探针：
//
//	200  state == running 且全部检查项通过
//	503  starting / draining / 任一检查项失败或超时
//
// 响应体形如 {"status":"ok"}、{"status":"draining"}、
// {"status":"unhealthy","error":"postgres: connection refused"}。
//
// 注意：核心的 Check 返回 errors.Join，失败项已经带名字前缀；
// 如果将来需要"逐项列出通过/失败"，需要在核心加一个返回结构化结果的 Report 方法。
func ReadinessHandler(h *ignite.Health, opts ...Option) http.Handler {
	o := &options{checkTimeout: DefaultCheckTimeout}
	for _, fn := range opts {
		if fn != nil {
			fn(o)
		}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch h.State() {
		case ignite.StateStarting:
			write(w, http.StatusServiceUnavailable, statusResponse{Status: "starting"})
			return
		case ignite.StateDraining:
			write(w, http.StatusServiceUnavailable, statusResponse{Status: "draining"})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), o.checkTimeout)
		defer cancel()

		if err := h.Check(ctx); err != nil {
			write(w, http.StatusServiceUnavailable, statusResponse{Status: "unhealthy", Error: err.Error()})
			return
		}
		write(w, http.StatusOK, statusResponse{Status: "ok"})
	})
}

func write(w http.ResponseWriter, code int, body statusResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
