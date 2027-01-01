// Command wire 是 start 示例的另一种装配形态：Bootstrap 进 Google Wire 的依赖图。
// 配置、业务组件、接口与上级目录的手工形态是同一份代码，这里只把装配点换成注入器。
//
// 与手工形态相比少掉的是“接线”本身：没有一行 New 一个业务组件、取一次 starter 的产物、登记一个收尾——
// 业务组件的构造、产物的传递、收尾的登记都由 provider 之间的依赖关系决定，加组件就是加 provider。
// 改动 wire.go 或任何 provider 之后重新生成（wire 是 go.mod 里声明的 tool）：
//
//	go tool wire ./...
//
// 生成物 wire_gen.go 要提交；提交前用 go tool wire diff ./... 确认它与注入器一致。
package main

import (
	"context"
	"fmt"
	"os"
	"syscall"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/_examples/start/internal/appconfig"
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
	if err := run(context.Background(), cfg, orbit.WithSignals(os.Interrupt, syscall.SIGTERM)); err != nil {
		fmt.Fprintln(os.Stderr, "service exited with error:", err)
		os.Exit(1)
	}
}

// deps 是注入器的产物：依赖图造出来的句柄。它是纯数据，没有方法——没有人从这里“解析”依赖。
// 装配点要打启动日志，所以两个 server 在这里；连接池与 Store 只存在于图里。
type deps struct {
	// Boot 是装配层。它是第一个字段：Wire 按字段顺序构造依赖，Bootstrap 因此最先建、最后回滚。
	Boot *start.Bootstrap
	// Ops 是运维端口（Build 之后 Addr 可用）。
	Ops *ops.Server
	// Web 是业务端口（Build 之后 Addr 可用）。
	Web *webstarter.Server
}

// run 是装配点：让 Wire 造依赖图 → 把注入器的 cleanup 交给 Bootstrap → Run。
func run(ctx context.Context, cfg appconfig.Config, opts ...orbit.Option) error {
	d, cleanup, err := initialize(ctx, cfg)
	if err != nil {
		// 生成物已经按构造的逆序回滚了图里建好的资源；start.New 的 cleanup 在链的最末，
		// 所以 Bootstrap 里登记的 starter 资源（监听、连接池）也一并回滚了。
		return err
	}
	// 注入器的 cleanup 进 Bootstrap 的收尾表。它登记在全部 starter 资源之后，按逆序先执行：
	// 业务组件的收尾（Store.Close 要写库）跑在连接池关闭之前，与构造顺序严格相反。
	// 登记之后它归 Bootstrap 管——不要再 defer cleanup()，那会把业务组件的收尾执行两遍。
	if err := d.Boot.Cleanup(cleanup); err != nil {
		cleanup()
		return err
	}
	d.Boot.Logger().Info("service starting", "http_addr", d.Web.Addr(), "ops_addr", d.Ops.Addr())
	return d.Boot.Run(opts...)
}

// startOptions 是只为图里接线而存在的 provider：给 start.New 备选项。start.New 是可变参数，
// Wire 需要一个产出 []start.Option 的 provider。
//
// 不需要业务产物的 starter 声明在这里，与手工装配的 start.With 是同一行代码；业务 provider 用到它们的
// 产物时，由 starter 自己的 Provide（ops.Provide、sqlstarter.Provide）投影出来。
func startOptions() []start.Option {
	return []start.Option{start.With(
		ops.Starter,
		sqlstarter.Starter.With(sqlstarter.WithLogging()), // SQL 访问日志（Debug 级），记到装配层的日志器
	)}
}
