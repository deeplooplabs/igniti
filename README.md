# ignite

精简的、现代化的、无黑魔法的 Go 应用开发框架 —— `lynx` 的继任者。

当前阶段：**核心与常用 contrib 已实现**（设计定稿；测试统一走 `hack/test.sh -race`，未覆盖项见 [docs/COVERAGE.md](docs/COVERAGE.md)）。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/DESIGN.md](docs/DESIGN.md) | 核心模型：`Unit` / `Closer` / `Health` / `Event` / `Run` + 10 个选项；关停五阶段状态机；生命周期事件；内核准入标准 |
| [docs/CONFIG.md](docs/CONFIG.md) | 配置契约：静态 `Load` + 动态 `Store[T]` 快照 |
| [docs/MESSAGING.md](docs/MESSAGING.md) | 消息与投递模型（自建，不依赖私有 `messaging-go`）：`Publisher`/`Subscriptions` 分层、单物理 topic 泵 SPI、核心顺序并发、连续前缀位点提交、Ack/Retry/DLQ、Kafka 与内存驱动契约 |
| [docs/MESSAGING-REDESIGN.md](docs/MESSAGING-REDESIGN.md) | 消息模型重设计定稿与拍板记录（为什么废弃 v0.2 `Router` 方案、蓝本取舍与 ignite 化改造） |
| [docs/COVERAGE.md](docs/COVERAGE.md) | lynx 功能集覆盖复核与决议记录 |
| [docs/MIGRATION.md](docs/MIGRATION.md) | 从 lynx 迁移：完整示例、逐项映射、Wire 集成、渐进桥接 |

## 目录

```
ignite/          module github.com/deeplooplabs/ignite（核心：零第三方依赖，不 import net/http）
├─ ignitetest/   核心的测试配套（Run / Logger / Events 记录器）
├─ go.work       本地多模块联调工作区（含本地路径 replace，不影响下游）
├─ hack/test.sh  全模块测试脚本
├─ hack/kafka-it.sh  Kafka 真实 broker 集成测试脚本（自动起/清理 Docker KRaft Kafka）
├─ _examples/      常见场景示例（每个子目录是独立 go.mod；_ 前缀使根 module ./... 自动忽略它们）
│  ├─ http/  lifecycle/  messaging/  messaging-kafka/  schedule/  ha/  grpc/  testing/
└─ contrib/
   ├─ module github.com/deeplooplabs/ignite/contrib（核心扩展 module，零第三方）
   │  ├─ http/      *http.Server → Unit 适配器（包名 http，构造函数 New）
   │  ├─ health/    Readiness / Liveness handler
   │  ├─ web/       HTTP 日常件：中间件链（RequestID/AccessLog/Recover/Timeout/MaxBody）+ JSON/Decode/Problem/Handle + NewServer + MountHealth
   │  ├─ ordered/   顺序启动组合子（可选 Ready 接口）
   │  ├─ debug/     运维 Handler：pprof + /loglevel（slog.LevelVar）+ /version
   │  ├─ log/       slog 接线：Config/NewHandler + StdlibJSON/StdlibText + Flushable/Closer + 请求级 attrs（不 import 核心）
   │  └─ wire/      Wire cleanup 的幂等 Closer 适配（不接管生命周期）
   ├─ clock/      独立 go.mod：时间接缝 Clock + 公开 Fake（零依赖）
   ├─ config/     独立 go.mod：强类型加载 + Store[T] 动态快照（require yaml.v3）
   ├─ messaging/   独立 go.mod：Topic / Publishers / Subscriptions(Unit) / Sender-Receiver 泵 SPI（零依赖；子包 memory 为同构内存引擎）
   ├─ messaging-kafka/  独立 go.mod：显式 Client + 单物理 topic Sender/Receiver（package kafka，建议显式 import，segmentio/kafka-go，连续前缀同步提交位点）
   ├─ grpc/       独立 go.mod：*grpc.Server → Unit（package grpc，GracefulStop + 预算兜底 Stop）
   ├─ schedule/   独立 go.mod：Scheduler 即 Unit（cron/间隔调度，任务 ctx 随 Run 取消）
   ├─ registry/   独立 go.mod：Registrar 即 Unit + Deregister（摘流动作）+ Discovery/Watch
   └─ cluster/    独立 go.mod：Singleton 即 Unit（每任期全新调用 termFunc，丢租约先取消并 join）
```

按依赖边界分 module：薄适配/小工具合并进 `contrib` 核心扩展 module（只依赖核心、零第三方）；有第三方依赖的（`config`/`grpc`/`schedule`）、被多模块复用的小基础件（`clock`）以及独立领域子系统（`messaging`/`registry`/`cluster`）各自独立 `go.mod`，按需 `go get`。module path 与目录路径一致，所以合并/拆分都不改变 import 路径。`contrib/grpc` 会引入 `google.golang.org/grpc` 及其少量传递依赖（protobuf、x/net、genproto），`contrib/messaging-kafka` 引 `segmentio/kafka-go`（其运行时依赖 compress/lz4/scram/x-net），`config` 引 `yaml.v3`，`schedule` 引 `robfig/cron/v3`（其本身零传递依赖）；其余模块零第三方依赖。

核心的依赖图是平的：子包不需要 import 核心（结构化类型），核心也不 import 任何子包。

## 示例（[`_examples/`](_examples/)）

8 个常见场景的可运行示例，**每个目录独立一个 module**（只声明自己用到的依赖），并全部纳入根 `go.work` 与 `hack/test.sh`：

| 示例 | 场景 |
|---|---|
| [`http`](_examples/http/) | HTTP 微服务：静态配置、探针、独立运维端口（`/loglevel`/pprof）、摘流优雅停机、LIFO 关资源 |
| [`lifecycle`](_examples/lifecycle/) | 自然完成不拖死别人、fail-fast 跳过 drain、`context.Cause`、自定义取消原因与 LIFO 关闭 |
| [`messaging`](_examples/messaging/) | 内存消息引擎开箱即跑：Publishers/Subscriptions 分工、Retry + DLQ、按 Key 顺序并发、零自动 header |
| [`messaging-kafka`](_examples/messaging-kafka/) | 真实 Kafka（`docker compose` 一键起 broker 并预建 topic）、显式 Client、`WithClosers(kc, pubs)`、位点 Flush |
| [`schedule`](_examples/schedule/) | 定时调度：`Every`/`Cron`、`WithExclusive`、`WithTaskTimeout`、`WithLock` 接缝、`clock.Fake` 测试 |
| [`ha`](_examples/ha/) | 高可用：注册 + `WithDrain(Deregister)` 摘流 + `Singleton` 选主单活切换不双跑 |
| [`grpc`](_examples/grpc/) | gRPC：免 protoc 手写 `ServiceDesc`、`GracefulStop` 与预算耗尽强制 `Stop` |
| [`testing`](_examples/testing/) | 测试范式：`ignitetest` 三件套边界、`clock.Fake` 无 sleep 定时测试、`httptest` 探针、`t.Parallel` |

在每个示例目录下 `go run .` 即可运行（除 `messaging-kafka` 需先 `docker compose up -d` 外，其余全部零外部依赖）。各示例的测试同样带 `-race` 可独立运行。

## 测试

多 module 仓库下 `./...` 不会跨 module（且根目录 `./...` 还会忽略 `_` 前缀的 `_examples`），直接 `go test ./...` 会漏测 `contrib/` 与 `_examples/` 下的全部独立模块。统一用 `hack/test.sh`（自动发现所有 `go.mod`、校验都在 `go.work` 的 `use` 中并逐个进入模块目录跑测试）：

```bash
bash hack/test.sh          # 逐 module 跑测试（默认 -timeout=120s）+ 独立 module 的 GOWORK=off 编译校验
bash hack/test.sh -race    # 加竞态检测
bash hack/kafka-it.sh -race # Kafka 真实 broker 集成测试（Docker 自动起容器并清理）
```

## 一眼看懂

```go
func run(ctx context.Context) error {
	cfg, err := config.Load(AppConfig{HTTPAddr: ":8080"}, config.WithFile(os.Getenv("CONFIG_FILE")))
	if err != nil {
		return err
	}

	ln, err := net.Listen("tcp", cfg.HTTPAddr) // 先接线：端口冲突当场报错，ln.Addr() 立即可知
	if err != nil {
		return err
	}

	h := ignite.NewHealth()
	h.Add("postgres", db.PingContext)

	mux := http.NewServeMux()
	web.MountHealth(mux, h) // 挂 GET /healthz/live 与 GET /healthz/ready

	handler := web.Chain(mux, // 第一个是最外层、最先执行
		web.RequestID(),
		web.AccessLog(logger),
		web.Recover(logger),
		web.MaxBody(1<<20),
		web.Timeout(30*time.Second),
	)

	return ignite.Run(ctx,
		[]ignite.Unit{ignite.Named("http", ignitehttp.New(web.NewServer(handler), ln))}, // contrib/http 包名是 http，这里用 ignitehttp 别名
		ignite.WithLogger(logger),
		ignite.WithHealth(h),
		ignite.WithDrainTimeout(5*time.Second),
	)
}
```
