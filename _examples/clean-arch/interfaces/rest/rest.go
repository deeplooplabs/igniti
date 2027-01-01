// Package rest 是订单上下文的入站适配器（HTTP）：业务路由与错误映射。
//
// 它把 HTTP 请求翻译成用例调用，再把结果呈现为 JSON：线上的请求与响应形状定义在这里，
// 不跟着领域结构走。监听、超时、中间件链、探针与 http.Server 不在这里——它们由
// contrib/web/starter 按 orbit.server.http 的配置代建；本包只产出根 http.Handler，
// 在组合根经 webstarter.Provide 交给 starter，业务路由与健康探针因此落在同一棵路由树、过同一条中间件链。
package rest

import (
	"log/slog"
	"net/http"

	"github.com/google/wire"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/orderapp"
	"github.com/deeplooplabs/orbit/contrib/web"
)

// ProviderSet 贡献业务路由的根 handler。入站适配器只依赖应用服务，不认识仓储的具体实现。
var ProviderSet = wire.NewSet(Handler)

// Handler 组装业务路由，作为根 handler 交给 web starter。错误到 HTTP 响应的映射只有
// handler 选项里的一处，见 problem。
func Handler(orders *orderapp.Service, logger *slog.Logger) http.Handler {
	handles := []web.HandlerOption{
		web.WithErrorMapper(problem),
		web.WithHandlerLogger(logger), // 5xx 的原始错误记到装配层的日志器，而不是 slog.Default()
	}
	mux := http.NewServeMux()
	mux.Handle("POST /orders", web.Handle(createOrder(orders), handles...))
	mux.Handle("GET /orders/{id}", web.Handle(getOrder(orders), handles...))
	return mux
}
