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
ignite/          核心：只依赖标准库，不 import net/http
├─ ignitetest/   核心的测试配套（Run / Logger / Events 记录器）
└─ contrib/      非核心扩展
   ├─ config/    强类型加载 + Store[T] 动态快照 + Source
   ├─ eventbus/  Topic[T] / Bus / Transport / Invoke（唯一执行点）
   ├─ health/    Readiness / Liveness handler
   ├─ httpx/     *http.Server → Unit 适配器
   ├─ clock/     时间接缝 + 公开 Fake
   └─ ordered/   顺序启动组合子（可选 Ready 接口）
```

核心的依赖图是平的：子包不需要 import 核心（结构化类型），核心也不 import 任何子包。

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
		[]ignite.Unit{ignite.Named("http", httpx.Unit(&http.Server{Handler: mux}, ln))},
		ignite.WithLogger(logger),
		ignite.WithHealth(h),
		ignite.WithDrainTimeout(5*time.Second),
	)
}
```
