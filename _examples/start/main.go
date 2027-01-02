// Command start 是“装配层”示例：用 contrib/start 把一个服务启动时要写的那套样板收成几行——
// 加载配置、登记一组 provider，日志、健康注册表、关停预算与各模块的连接都由装配层按配置建好，
// 业务组件用普通构造函数拼装。
// 它 clone 下来就能跑：数据库是示例自带的内存驱动（internal/kvdriver），不需要任何外部服务。
//
//	internal/appconfig   配置：start.Config 内嵌在 orbit 段里，各 starter 的段并列声明
//	internal/kvdriver    示例专用的内存 database/sql 驱动
//	internal/kv          业务组件：KV 存储，从 sql starter 的产物里按名字取库
//	internal/api         业务 HTTP 接口：根 handler 是依赖图里的一个产物
//	internal/ops         运维端口：手写的一个 starter
package main

import (
	"context"
	"fmt"
	"os"
	"syscall"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/_examples/start/internal/api"
	"github.com/deeplooplabs/orbit/_examples/start/internal/appconfig"
	"github.com/deeplooplabs/orbit/_examples/start/internal/kv"
	"github.com/deeplooplabs/orbit/_examples/start/internal/ops"
	sqlstart "github.com/deeplooplabs/orbit/contrib/sql/start"
	"github.com/deeplooplabs/orbit/contrib/start"
	webstart "github.com/deeplooplabs/orbit/contrib/web/start"

	// 驱动 example-kv 由应用 import 注册：contrib/sql 与它的 starter 都不替你 import 驱动。
	_ "github.com/deeplooplabs/orbit/_examples/start/internal/kvdriver"
)

func main() {
	// CONFIG_FILE 为空时跳过文件、用代码默认值；ORBIT_SERVER_HTTP_ADDR 等环境变量可以覆盖。
	cfg, err := appconfig.Load(os.Getenv("CONFIG_FILE"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(1)
	}
	// 信号显式声明。此时日志器还没建（它在 Bootstrap 里），所以失败信息直接写 stderr。
	err = run(context.Background(), cfg, orbit.WithSignals(os.Interrupt, syscall.SIGTERM))
	if err != nil {
		fmt.Fprintln(os.Stderr, "service exited with error:", err)
		os.Exit(1)
	}
}

// run 是装配点，两步：登记 provider → Run。
// 没有任何一步需要写“建日志器、建 Health、挑内核选项、排 closer 顺序”，也没有一行 New 一个组件：
// 调用顺序由依赖关系决定——webstart.New 的根 handler 来自 api.NewHandler，api.NewHandler 要
// kv.New 的产物，kv.New 要 sqlstart.New 的产物——装配层按它建好一切，失败时逆序回滚。
func run(ctx context.Context, cfg appconfig.Config, opts ...orbit.Option) error {
	// 1. 装配层：整份配置连同 provider 一起交给 start.New，剩下的都由它来做。日志、健康注册表、
	//    事件作用域与四个关停预算来自配置的 orbit 段；每个 provider 的配置段由装配层按类型在配置里
	//    找到并传入。任何一步失败，已建好的资源在这里就逆序回滚完，不带病启动。
	boot, abort, err := start.New(ctx, cfg, start.Provide(
		ops.New,      // 运维端口：这里手写的一个 starter
		sqlstart.New, // 数据库连接池
		start.Value([]sqlstart.Option{sqlstart.WithLogging()}), // SQL 访问日志（Debug 级），记到装配层的日志器
		kv.New,         // 业务组件：KV 存储
		api.NewHandler, // 业务路由的根 handler：交给 webstart.New
		webstart.New,   // 业务端口：监听、挂探针、装中间件链
	))
	if err != nil {
		return err // 端口冲突、数据库连不上、配置写错都在这一行报错
	}
	// 没走到 Run（启动前取消）时逆序回滚已建好的资源；Run 之后只负责最后一次刷日志。
	defer abort()

	boot.Logger().Info("service starting",
		"http_addr", start.Resolve[*webstart.Server](boot).Addr(),
		"ops_addr", start.Resolve[*ops.Server](boot).Addr(),
	)
	// 2. Run：阻塞到进程收到信号，按登记的逆序收尾后返回。
	return boot.Run(opts...)
}
