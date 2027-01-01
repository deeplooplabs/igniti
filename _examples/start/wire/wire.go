//go:build wireinject

package main

import (
	"context"

	"github.com/deeplooplabs/orbit/_examples/start/internal/api"
	"github.com/deeplooplabs/orbit/_examples/start/internal/appconfig"
	"github.com/deeplooplabs/orbit/_examples/start/internal/kv"
	"github.com/deeplooplabs/orbit/_examples/start/internal/ops"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
	"github.com/deeplooplabs/orbit/contrib/start"
	webstarter "github.com/deeplooplabs/orbit/contrib/web/starter"
	"github.com/google/wire"
)

// initialize 是 Wire 注入器：输入配置，输出依赖图造出来的句柄（deps）和一条 cleanup 链。
// 它只负责造依赖，不做装配决策——跑哪些 unit、登记哪些 closer，由各 starter 与 provider 自己完成。
//
// 失败路径由生成物负责：任何一个 provider 出错，已经成功的 provider 的 cleanup 按构造的逆序被调用，
// start.New 的 cleanup 在链的最末，所以 Bootstrap 里登记的 starter 资源也会被回滚。
func initialize(ctx context.Context, cfg appconfig.Config) (*deps, func(), error) {
	wire.Build(
		// 装配层。deps 的第一个字段是 *start.Bootstrap，Wire 按字段顺序构造，它因此最先建。
		// start.New 收应用的整份配置，在图里由它自己按类型找各个 starter 的段。
		wire.Bind(new(any), new(appconfig.Config)),
		start.New,
		startOptions, // start.New 是可变参数：给 Wire 一个产出 []start.Option 的 provider
		start.Logger, // 投影：业务构造函数要的 *slog.Logger 取自 Bootstrap

		// 业务组件只拿到自己的配置段，不认识整份 appconfig.Config。
		wire.FieldsOf(new(appconfig.Config), "API"),

		// starter：不需要业务产物的声明在 startOptions 里，这里只把它们的产物投影出来（ops、sql）；
		// 需要业务产物的经各自的 Provide 启用（web 要业务产出的根 handler）。先后由依赖关系决定，
		// 实际顺序见 wire_gen.go。
		ops.Provide,
		sqlstarter.Provide,
		webstarter.Provide,

		// 业务组件：普通构造函数直接进图，不 import Wire。
		kv.New,
		api.NewHandler,

		// 装配点要用的句柄装进 deps；图里的其余依赖（连接池、Store）只存在于图里。
		wire.Struct(new(deps), "*"),
	)
	return nil, nil, nil
}
