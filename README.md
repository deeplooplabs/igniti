# ignite

精简的、现代化的、无黑魔法的 Go 应用开发框架 —— `lynx` 的继任者。

当前阶段：**骨架**（设计已定稿，实现进行中）。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/DESIGN.md](docs/DESIGN.md) | 核心模型：`Unit` / `Closer` / `Health` / `Event` / `Run` + 9 个选项；关停五阶段状态机；生命周期事件；内核准入标准 |
| [docs/CONFIG.md](docs/CONFIG.md) | 配置契约：静态 `Load` + 动态 `Store[T]` 快照 |
| [docs/COVERAGE.md](docs/COVERAGE.md) | lynx 功能集覆盖复核与决议记录 |
| [docs/MIGRATION.md](docs/MIGRATION.md) | 从 lynx 迁移：完整示例、逐项映射、Wire 集成、渐进桥接 |

## 目录

```
ignite/          module github.com/deeplooplabs/ignite（核心：零第三方依赖，不 import net/http）
├─ ignitetest/   核心的测试配套（Run / Logger / Events 记录器）
├─ go.work       本地多模块联调工作区（含本地路径 replace，不影响下游）
├─ hack/test.sh  全模块测试脚本
└─ contrib/
   ├─ module github.com/deeplooplabs/ignite/contrib（核心扩展 module，纯标准库 + 核心）
   │  ├─ http/      *http.Server → Unit 适配器（包名 http，构造函数 New）
   │  ├─ health/    Readiness / Liveness handler
   │  ├─ clock/     时间接缝 + 公开 Fake
   │  └─ ordered/   顺序启动组合子（可选 Ready 接口）
   ├─ config/     独立 go.mod：强类型加载 + Store[T] 动态快照（require yaml.v3）
   └─ eventbus/   独立 go.mod：Topic[T] / Bus / Transport / Invoke（零依赖）
```

按依赖边界分 module：纯标准库薄适配合并进 `contrib` 核心扩展 module；有第三方依赖（`config`）或独立演进的大模块（`eventbus`、未来的 `grpc`/kafka/otel 等）各自独立 `go.mod`，按需 `go get`。module path 与目录路径一致，所以合并/拆分都不改变 import 路径。

核心的依赖图是平的：子包不需要 import 核心（结构化类型），核心也不 import 任何子包。

## 测试

多 module 仓库下 `./...` 不会跨 module，直接 `go test ./...` 会漏测 `contrib/config` 与 `contrib/eventbus`。统一用：

```bash
bash hack/test.sh          # 逐 module 跑测试 + 独立 module 的 GOWORK=off 编译校验
bash hack/test.sh -race    # 加竞态检测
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
	mux.Handle("GET /healthz/ready", health.ReadinessHandler(h))

	return ignite.Run(ctx,
		[]ignite.Unit{ignite.Named("http", ignitehttp.New(&http.Server{Handler: mux}, ln))}, // contrib/http 包名是 http，这里用 ignitehttp 别名
		ignite.WithLogger(logger),
		ignite.WithHealth(h),
		ignite.WithDrainTimeout(5*time.Second),
	)
}
```
