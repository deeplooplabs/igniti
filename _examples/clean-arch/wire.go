//go:build wireinject

package main

import (
	"context"

	"github.com/deeplooplabs/orbit/contrib/start"
	"github.com/google/wire"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/orderapp"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/kafka"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/postgres"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/consumer"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/rest"
	kafkastarter "github.com/deeplooplabs/orbit/contrib/messaging/kafka/starter"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
	webstarter "github.com/deeplooplabs/orbit/contrib/web/starter"
)

// initialize 是 Wire 注入器：输入配置，输出依赖图造出来的句柄（deps）和一条 cleanup 链。
// 它只负责造依赖，不做装配决策——启用哪些 starter、跑哪些 unit、登记哪些收尾，
// 由各 starter 与 provider 在构造时登记进 Bootstrap。
//
// 改动本文件或任何 provider 之后重新生成（wire 是 go.mod 里声明的 tool，不需要单独安装）：
//
//	go tool wire ./...
//
// 不要用 go generate：生成物自带的 go:generate 指令带 -mod=mod，在仓库的 go.work 下会报错。
// 生成物 wire_gen.go 要提交；提交前用 go tool wire diff ./... 确认它与注入器一致。
// 失败路径由生成物负责：任何一个 provider 出错，已经成功的 provider 的 cleanup 按构造的逆序被调用。
func initialize(ctx context.Context, cfg Config) (*deps, func(), error) {
	wire.Build(
		// 装配层。deps 的第一个字段是 *start.Bootstrap，Wire 按字段顺序构造，它因此最先建。
		// start.New 收应用的整份配置，在图里由它自己按类型找到 start.Config 与各 starter 的段。
		wire.Bind(new(any), new(Config)),
		start.New,
		startOptions, // start.New 是可变参数：给 Wire 一个产出 []start.Option 的 provider
		start.Logger, // 投影：业务构造函数要的 *slog.Logger 取自 Bootstrap

		// 业务组件只拿到自己的配置段，不认识整份 Config（outbox relay 是唯一有配置段的业务组件）。
		wire.FieldsOf(new(Config), "Outbox"),

		// starter 的产物投影出来给适配器用。sql 与 kafka 声明在 startOptions 里，这里的 Provide 不带定制、
		// 幂等，只取出产物；web 要业务产出的根 handler，所以经 Provide 在图里启用。先后由依赖关系决定，
		// 实际顺序见 wire_gen.go。
		sqlstarter.Provide,
		kafkastarter.Provide,    // *kafkastarter.Kafka：入站适配器在它上面挂 handler
		kafkastarter.Publishers, // *messaging.Publishers：只要发布功能的出站适配器不必见到 *kafkastarter.Kafka
		webstarter.Provide,

		// 应用层：普通构造函数直接进图——应用层不 import Wire，所以不定义 ProviderSet。
		// relay 的时间端口由应用层自己定义，组合根提供真实时钟。
		orderapp.NewService,
		outbox.NewRelay,
		newOutboxClock,
		// 适配器各带 ProviderSet；端口到实现的绑定（wire.Bind）写在实现一侧。
		postgres.ProviderSet,
		kafka.ProviderSet,
		rest.ProviderSet,
		consumer.ProviderSet,
		// 后台任务：构造即登记 unit。
		newRelayUnit,
		// 装配点要用的句柄装进 deps（含未导出字段）；图里的其余依赖只存在于图里。
		wire.Struct(new(deps), "*"),
	)
	return nil, nil, nil
}
