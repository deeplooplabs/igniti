// Package health 提供 igniti.Health 的 HTTP 呈现层。
//
// 核心只管状态与检查（Register / State / Check / Report），路径、响应体、状态码、超时策略
// 都在这里，因此可以独立演进；不用这个包也完全可以，自己读 h.State() 与
// h.Check(ctx) / h.Report(ctx) 就能接 gRPC health、Prometheus、Consul。
package health

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/deeplooplabs/igniti"
)

// DefaultCheckTimeout 是就绪探针执行检查项的默认预算。
const DefaultCheckTimeout = 2 * time.Second

// Option 配置就绪探针。
type Option func(*options)

type options struct {
	checkTimeout time.Duration
}

// WithCheckTimeout 覆盖检查项预算（默认 DefaultCheckTimeout）。
// 0 = 零预算（生效：检查项立刻拿到已取消的 ctx，按时返回 503）；
// 负数非法，ReadinessHandler 构造期返回错误。
func WithCheckTimeout(d time.Duration) Option {
	return func(o *options) {
		o.checkTimeout = d
	}
}

type statusResponse struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

// LivenessHandler 返回存活探针：恒 200，只反映进程本身是否活着，
// 绝不调用业务检查项。
func LivenessHandler(h *igniti.Health) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		write(w, http.StatusOK, statusResponse{Status: "ok"})
	})
}

// ReadinessHandler 返回就绪探针：
//
//	200  state == igniti.StateRunning 且全部检查项通过（此时响应体 JSON 的 status 字段为 "ok"）
//	503  starting / draining / 任一检查项失败或超时
//
// 响应体形如：
//
//	{"status":"ok","checks":{"postgres":"ok"}}
//	{"status":"unhealthy","checks":{"postgres":"connection refused","redis":"ok"}}
//	{"status":"draining"}
//
// 超时与取消由 WithCheckTimeout（默认 2s）控制的 ctx 决定：即使某个业务检查函数卡死不响应 ctx，
// 本 handler 也会在预算到期时按时返回 503，未完成项在 checks 里标记为 context deadline exceeded。
//
// 检查预算为负数（WithCheckTimeout 非法值）时返回错误。
func ReadinessHandler(h *igniti.Health, opts ...Option) (http.Handler, error) {
	o := &options{checkTimeout: DefaultCheckTimeout}
	for _, fn := range opts {
		if fn != nil {
			fn(o)
		}
	}
	if o.checkTimeout < 0 {
		return nil, fmt.Errorf("health: check timeout must not be negative, got %s", o.checkTimeout)
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch h.State() {
		case igniti.StateStarting:
			write(w, http.StatusServiceUnavailable, statusResponse{Status: "starting"})
			return
		case igniti.StateDraining:
			write(w, http.StatusServiceUnavailable, statusResponse{Status: "draining"})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), o.checkTimeout)
		defer cancel()

		report := h.Report(ctx)
		healthy := true
		var checks map[string]string
		if len(report) > 0 {
			checks = make(map[string]string, len(report))
			for name, err := range report {
				if err != nil {
					healthy = false
					checks[name] = err.Error()
				} else {
					checks[name] = "ok"
				}
			}
		}
		if !healthy {
			write(w, http.StatusServiceUnavailable, statusResponse{Status: "unhealthy", Checks: checks})
			return
		}
		write(w, http.StatusOK, statusResponse{Status: "ok", Checks: checks})
	}), nil
}

func write(w http.ResponseWriter, code int, body statusResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
