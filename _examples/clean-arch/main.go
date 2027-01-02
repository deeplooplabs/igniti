// Command clean-arch 是“生产形态 Golden Path”示例：DDD/Clean 分层 + 装配层（contrib/start）+
// HTTP API + PostgreSQL（事务性 outbox）+ Kafka。
//
// 它演示的不是业务功能，而是一个服务怎么按层组织、怎么装配：
//
//	domain/            领域层：聚合、领域事件、仓储端口（零依赖）
//	application/       应用层：用例与出站端口（只依赖领域层）
//	interfaces/        接口层（入站适配器）：HTTP、事件消费
//	infrastructure/    基础设施层（出站适配器）：PostgreSQL、Kafka
//	*.go（根目录）      组合根：装配点（start.Provide 登记全部 provider）与配置
//
// 依赖方向只能从外向内。连接、监听、探针、unit 与收尾的登记由各 starter 完成，业务组件的构造由
// provider 之间的依赖关系决定；装配点（app.go 的 run）只有两步：登记 provider → Run。
//
// 运行与配置见本目录 README.md。
package main

import (
	"context"
	"fmt"
	"os"
	"syscall"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/config"
)

func main() {
	// CONFIG_FILE 为空时跳过文件、用代码默认值；ORBIT_SERVER_HTTP_ADDR 等环境变量可以覆盖。
	cfg, err := config.Load(Default(), config.WithFile(os.Getenv("CONFIG_FILE")))
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(1)
	}
	// 信号显式声明。此时日志器还没建（它在 Bootstrap 里，按 orbit.logging 配置），所以失败信息直接写 stderr。
	if err := run(context.Background(), cfg, orbit.WithSignals(os.Interrupt, syscall.SIGTERM)); err != nil {
		fmt.Fprintln(os.Stderr, "service exited with error:", err)
		os.Exit(1)
	}
}
