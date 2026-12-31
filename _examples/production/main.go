// Command production 是“生产形态 Golden Path”示例：DDD/Clean 分层 + Wire 依赖注入 +
// HTTP API + PostgreSQL（事务性 outbox）+ Kafka。
//
// 它演示的不是业务功能，而是一个服务怎么按层组织、怎么装配：
//
//	domain/            领域层：聚合、领域事件、仓储端口（零依赖）
//	application/       应用层：用例与出站端口（只依赖领域层）
//	interfaces/        接口层（入站适配器）：HTTP、事件消费
//	infrastructure/    基础设施层（出站适配器）：PostgreSQL、Kafka
//	*.go（根目录）      组合根：Wire 注入器 + 装配点
//
// 依赖方向只能从外向内；Wire 也只造依赖，跑哪些 unit、注册哪些探针、关哪些资源，
// 全在 app.go 的 run 里用普通 Go 写。
//
// 运行与配置见本目录 README.md。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/deeplooplabs/igniti/contrib/config"
)

func main() {
	// CONFIG_FILE 为空时跳过文件、用代码默认值；HTTP_ADDR 等环境变量可以覆盖。
	cfg, err := config.Load(Default(), config.WithFile(os.Getenv("CONFIG_FILE")))
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	if err := run(context.Background(), cfg, logger); err != nil {
		logger.Error("service exited with error", "err", err)
		os.Exit(1)
	}
}
