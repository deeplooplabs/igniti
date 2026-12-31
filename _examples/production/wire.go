//go:build wireinject

package main

import (
	"context"
	"log/slog"

	"github.com/deeplooplabs/igniti"
	"github.com/google/wire"

	"github.com/deeplooplabs/igniti/_examples/production/application/orderapp"
	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/_examples/production/infrastructure/kafka"
	"github.com/deeplooplabs/igniti/_examples/production/infrastructure/postgres"
	"github.com/deeplooplabs/igniti/_examples/production/interfaces/consumer"
	"github.com/deeplooplabs/igniti/_examples/production/interfaces/rest"
)

// build 是 Wire 注入器：输入配置与 logger，输出依赖图造出来的句柄（deps）和一条 cleanup 链。
// 它只负责造依赖，不做任何装配决策——跑哪些 unit、注册哪些探针、关哪些资源，
// 全在 app.go 的 run 里用普通 Go 写。
//
// 改动本文件或任何 provider 之后重新生成（wire 是 go.mod 里声明的 tool，不需要单独安装）：
//
//	go tool wire ./...
//
// 不要用 go generate：生成物自带的 go:generate 指令带 -mod=mod，在仓库的 go.work 下会报错。
// 生成物 wire_gen.go 要提交；提交前用 go tool wire diff ./... 确认它与注入器一致。
// 失败路径由生成物负责：任何一个 provider 出错，已经成功的 provider 的 cleanup 按构造的逆序被调用。
func build(ctx context.Context, cfg Config, logger *slog.Logger) (*deps, func(), error) {
	wire.Build(
		igniti.NewHealth, // 空的检查注册表；检查项在装配点显式 Register
		newOutboxClock,   // 应用层定义时间端口，组合根提供真实时钟
		// 每个适配器只拿到自己的配置段，不认识整份 Config。
		wire.FieldsOf(new(Config), "HTTP", "Postgres", "Kafka", "Outbox", "Consumer"),
		// 应用层：普通构造函数直接进图——应用层不 import Wire，所以不定义 ProviderSet。
		orderapp.NewService,
		outbox.NewRelay,
		// 基础设施层（出站适配器）：各自的 ProviderSet 里带 wire.Bind，把实现绑到领域层与应用层的端口上。
		postgres.ProviderSet,
		kafka.ProviderSet,
		// 接口层（入站适配器）：只依赖应用服务与句柄，不认识仓储的具体实现。
		rest.ProviderSet,
		consumer.ProviderSet,
		// 装配：各适配器贡献的 unit 在这里显式列出。
		newUnits,
		// 装配点要用的句柄装进 deps（含未导出字段）；图里的其余依赖只存在于图里。
		wire.Struct(new(deps), "*"),
	)
	return nil, nil, nil
}
