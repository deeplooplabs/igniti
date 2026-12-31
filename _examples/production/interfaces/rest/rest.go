// Package rest 是订单上下文的入站适配器（HTTP）：监听、路由、中间件与 http.Server。
//
// 它把 HTTP 请求翻译成用例调用，再把结果呈现为 JSON：线上的请求与响应形状定义在这里，
// 不跟着领域结构走。探针端点也挂在这里——检查项由组合根注册，适配器只负责呈现。
//
// 端口在这里提前 Listen：冲突当场报错，实际地址（含 ":0" 分配出的端口）立即可知。
package rest

import (
	"fmt"
	"log/slog"
	"net"
	"net/http"

	"github.com/google/wire"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/_examples/production/application/orderapp"
	"github.com/deeplooplabs/igniti/contrib/web"
)

// Config 配置 HTTP 监听。
type Config struct {
	// Addr 是监听地址；":0" 表示由系统分配端口。
	Addr string `yaml:"addr" env:"HTTP_ADDR"`
}

// ProviderSet 贡献监听、处理器与 http.Server。server 与 listener 最终由组合根用
// contrib/builtin/http 包成一个 unit。
var ProviderSet = wire.NewSet(
	Listen,
	Handler,
	Server,
)

// Listen 提前绑定端口。返回的 cleanup 交给 Wire：装配中途失败时释放；
// 正常运行时由 HTTP unit 的 Down 关闭监听，之后再关一次是无害的。
func Listen(cfg Config) (net.Listener, func(), error) {
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, nil, fmt.Errorf("rest: listen %s: %w", cfg.Addr, err)
	}
	return ln, func() { _ = ln.Close() }, nil
}

// Handler 组装业务路由、探针端点与中间件链（第一个中间件在最外层）。
// 错误到 HTTP 响应的映射只有 handler 选项里的一处，见 problem。
func Handler(orders *orderapp.Service, health *igniti.Health, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	handles := []web.HandlerOption{
		web.WithErrorMapper(problem),
		web.WithHandlerLogger(logger), // 5xx 的原始错误记到注入的 logger，而不是 slog.Default()
	}
	mux := http.NewServeMux()
	mux.Handle("POST /orders", web.Handle(createOrder(orders), handles...))
	mux.Handle("GET /orders/{id}", web.Handle(getOrder(orders), handles...))
	web.MountHealth(mux, health) // GET /healthz/live + GET /healthz/ready

	return web.Chain(mux,
		web.RequestID(),
		web.AccessLog(logger),
		web.Recover(logger),
		web.MaxBody(1<<10), // 请求体只有一个小 JSON，再大就是打错门了
	)
}

// Server 返回带安全默认超时的 *http.Server；不启动服务、不绑定端口。
func Server(handler http.Handler) (*http.Server, error) {
	return web.NewServer(handler)
}
