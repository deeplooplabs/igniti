// Command start 是“装配层”示例：用 contrib/start 把一个服务启动时要写的那套样板收成几行——
// 加载配置、声明要用哪些 starter，日志、健康注册表、关停预算与各模块的连接都由装配层按配置建好，
// 业务组件用普通构造函数拼装。
// 它 clone 下来就能跑：数据库是示例自带的内存驱动（internal/kvdriver），不需要任何外部服务。
//
// 本目录根下是手工装配形态；wire/ 子目录是同一个服务的 Google Wire 形态（Bootstrap 进依赖图）。
// 两处的配置、业务组件、接口完全相同，只有装配点不同。运行与对比见本目录 README.md。
//
//	internal/appconfig   配置：start.Config 内嵌在 orbit 段里，各 starter 的段并列声明
//	internal/kvdriver    示例专用的内存 database/sql 驱动
//	internal/kv          业务组件：KV 存储，从 sql starter 的产物里按名字取库
//	internal/api         业务 HTTP 接口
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
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
	"github.com/deeplooplabs/orbit/contrib/start"
	webstarter "github.com/deeplooplabs/orbit/contrib/web/starter"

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
	if err := run(context.Background(), cfg, orbit.WithSignals(os.Interrupt, syscall.SIGTERM)); err != nil {
		fmt.Fprintln(os.Stderr, "service exited with error:", err)
		os.Exit(1)
	}
}

// run 是装配点，三步：声明 starter → 拼业务组件 → Run。
// 没有任何一步需要写“建日志器、建 Health、挑内核选项、排 closer 顺序”，也没有一行 New 一个 starter。
func run(ctx context.Context, cfg appconfig.Config, opts ...orbit.Option) error {
	// 1. 装配层：整份配置连同 starter 声明一起交给 start.New，剩下的都由它来做。日志、健康注册表、
	//    事件作用域与四个关停预算来自配置的 orbit 段；每个 starter 的配置段按类型在配置里找到，
	//    由装配层构造。顺序就是书写顺序：业务端口排在最后，它起不来时前面建好的资源都由 New 逆序回滚。
	boot, abort, err := start.New(ctx, cfg, start.With(
		ops.Starter,
		sqlstarter.Starter.With(sqlstarter.WithLogging()), // SQL 访问日志（Debug 级），记到装配层的日志器
		webstarter.Starter,
	))
	if err != nil {
		return err // 端口冲突、数据库连不上、配置写错都在这一行报错
	}
	// 没走到 Run（装配失败、启动前取消）时逆序回滚已建好的资源；Run 之后只负责最后一次刷日志。
	defer abort()

	// 2. 业务组件：普通构造函数，依赖 starter 的产物（Get 取）。构造函数交出的收尾由 Attach 登记：
	//    它登记在 starter 之后，所以按逆序先于连接池执行——Store.Close 要写库，这个顺序是它成立的前提。
	store, closeStore, err := kv.New(sqlstarter.Starter.Get(boot), boot.Logger())
	if err := boot.Attach(closeStore, err); err != nil {
		return err
	}
	web := webstarter.Starter.Get(boot)
	api.Mount(web.Mux(), cfg.API, store, boot.Logger())

	boot.Logger().Info("service starting", "http_addr", web.Addr(), "ops_addr", ops.Starter.Get(boot).Addr())
	// 3. Run：阻塞到进程收到信号，按登记的逆序收尾后返回。
	return boot.Run(opts...)
}
