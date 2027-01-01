# orbit 配置契约（v0.1）

> 结论先行：**动态配置不需要"框架广播事件"，需要的是"可原子替换的快照 + 显式订阅"。** 静态配置与动态配置在**构造函数签名**上就能区分，不靠 tag、不靠反射、不靠全局查找。

## 1. 两条互不混淆的路径

| | 静态配置 | 动态配置 |
|---|---|---|
| 类型 | `T`（普通 struct，不可变） | `*config.Store[T]` |
| 语义 | 构造期依赖，变了要重建组件 | 运行期可调参数，变了立即生效 |
| 变更方式 | 改代码 / 改环境变量 → **重启进程** | `Store` 原子替换快照 |
| 例子 | 监听端口、DB DSN、broker 地址 | 日志级别、限流阈值、超时、特性开关、采样率 |

**判断标准只有一条：这个值变了，需要重建组件吗？** 需要 → 静态；不需要 → 动态。

lynx 把两者混在一套"全局 `app.Config()` 点分 key 动态查找"里，结果是：任何值都像是可热更新的，但没人说得清某个 key 变了到底哪些组件会生效。

## 2. 静态加载（一次性、纯函数）

```go
type Config struct {
	HTTPAddr string        `yaml:"http_addr" env:"APP_HTTP_ADDR"`
	Timeout  time.Duration `yaml:"timeout"   env:"APP_TIMEOUT"`
	Brokers  []string      `yaml:"brokers"   env:"APP_KAFKA_BROKERS"`
}

cfg, err := config.Load(Config{HTTPAddr: ":8080", Timeout: 5 * time.Second}, config.WithFile(path))
```

- 优先级只有一句：**代码字面量默认值 < YAML 文件 < 环境变量**；命令行参数由 `main` 解析后显式覆盖。
- 未知配置文件键报错（`yaml.Decoder.KnownFields(true)`，原生能力，不需要 400 行反射 walker）；**未知环境变量不检查**（容器里有一堆系统变量，语义不同）。
- 加载是 `Run` 之前的纯函数；结果不可变，传给各构造函数。

### 环境变量的两个入口

两种语义，互补而不是替代。都默认开启，`config.WithoutEnv()` 一起关闭。

| | `env` tag：变量覆盖键 | YAML 占位符：文件引用变量 |
|---|---|---|
| 写法 | 字段上 `env:"APP_HTTP_ADDR"` | 文件值里 `${APP_HTTP_ADDR}`、`${APP_HTTP_ADDR:-:8080}` |
| 没有配置文件（`WithFile("")`） | **可用** | 不可用（占位符只能长在文件的值里） |
| 文件省略的键 | **可被环境变量补上** | 不可用 |
| 值内组合 | 不可（变量必须带整个值） | **可用**：`dsn: postgres://app:${PGPASSWORD}@db/app` |
| 变量 → 键的映射对运维可见 | 要读 Go tag | 就在 YAML 里 |
| 写错变量名 | 静默不生效（未知环境变量不检查） | **加载报错**，带行号 |
| 格式 | YAML / JSON | 仅 YAML |

**`env` tag**

- 写完整名，可直接全局搜索定位；没有 `SetEnvPrefix` + key replacer 拼双下划线的坑。
- 必填项写 `env:"APP_KAFKA_BROKERS,required"`，缺失时 `Load` 返回 `config: env APP_KAFKA_BROKERS is required`；切片字段的环境变量用逗号分隔。
- 指针标量（`*int` / `*bool`）：环境变量一旦设置就新分配指针 —— 非 nil 即"显式设置"，不穿透写默认值里可能被共享的旧目标。
- 指针块（`*BatchingConfig` 这类"存在即开启"的块）：只在块已非 nil（文件或默认值种下）时覆盖块内带 tag 的叶子；**nil 块不会被环境变量凭空激活**。
- 递归只沿**结构体字段**向下，嵌套多深都行：`orbit.server.http.addr` 这样的路径，在 `Addr` 字段上写 tag 即可。**map 的值与结构体切片的元素进不去**：库名是 map 键的 `orbit.data.database.main.dsn` 这类值，只能用占位符 `${VAR}` 引用环境变量；map 字段上不要写 `env` tag，变量一旦设置 `Load` 就报 `config: env X: unsupported kind map`。
- `T` 必须是 struct：标量、切片、映射、指针这样的 `T` 在应用环境变量时返回 `config: T must be a struct, got int` 一类的错误。内嵌的结构体无论类型名是否导出都会递归进去（把未导出的 `base` 以 `yaml:",inline"` 内嵌是常见写法）；其余未导出字段不参与。

各模块 starter 的配置段（`contrib/start` 的 `start.Config`、`contrib/web/starter` 的 `webstarter.Config`、`contrib/sql/starter` 的 `sqlstarter.Config` 等）也是普通 struct 或以它为值的映射（`contrib/messaging/kafka/starter` 的 `kafkastarter.Config` 是 `map[string]Endpoint`）：应用把它们内嵌或并列进自己的配置结构体（装配层按类型找到它们，每一段恰好一处），加载、严格解码、环境变量覆盖都不变。形状见 [DESIGN.md](DESIGN.md) §16.1 与 [`_examples/start`](../_examples/start/README.md)。

**YAML 占位符**

```yaml
database:
  dsn: postgres://app:${PGPASSWORD}@db:5432/app  # 值内组合；未设置 → 报错
server:
  addr: ${SERVER_ADDR}             # 裸值：按展开后的文本判定类型（8080 是整数）
  timeout: ${SERVER_TIMEOUT:-30s}  # 未设置或为空串 → 默认值
  name: "${SERVER_NAME}"           # 带引号：一定是字符串（即使是 8080 / null）
  password: ${PGPASSWORD}          # 变量值里的 ": "、" #"、"[" 原样保留
```

- 展开发生在 YAML 解析**之后**、按节点进行，不是对原文做文本替换：密码里的 `#` 不会被当注释吃掉；裸值只重新判定类型，不会重新解析语法。
- 只展开**值**，不展开键（键变了结构就变了）。别名指向的节点只展开一次；环境变量的值里即使有 `${...}` 也原样保留，不会被再次展开。
- `${VAR}` 未设置报错：`config: parse config.yaml: line 7: env PGPASSWORD is not set (use ${PGPASSWORD:-default} to provide a fallback)` —— 绝不静默变成空字符串（空值在 YAML 里是 null，会把非指针标量清成零值）。
- `${VAR:-default}`：未设置**或为空串**时取默认值（与 shell 一致）；`${VAR:-}` 表示允许为空。占位符到配对的 `}` 结束，不支持嵌套。变量名只允许字母、数字、下划线。
- `$${VAR}` 转义为字面量 `${VAR}`。
- 流式集合（`[...]` / `{...}`）里的占位符必须加引号：`["${PORT}"]`。裸写的 `[${PORT}]` 不是合法 YAML（`{` 会开一个流式映射），解析阶段就失败。
- 未设置的变量、未知键、类型错误，报的行号都是**原文**的行号。
- 动态配置的 `YAMLDecoder` 走同一套规则。`WithoutEnv()` 下文件里出现占位符直接报错：文件已声明依赖环境，不能静默留成字面量。

## 3. 动态配置：`Store[T]`

```go
package config

// Store 持有一份不可变快照，可原子替换。
type Store[T any] struct{ /* unexported */ }

func NewStore[T any](initial T) *Store[T]
func (s *Store[T]) Get() T                        // 原子读；返回不可变快照
func (s *Store[T]) Set(next T)                    // 原子替换
func (s *Store[T]) OnChange(fn func(old, new T)) func() // 显式订阅，返回取消函数
func (s *Store[T]) Version() uint64               // 变更计数，便于日志与指标

// Source 是配置来源抽象：阻塞监听，变更时把完整原文交给 apply。
type Source interface {
	Watch(ctx context.Context, apply func(raw []byte) error) error
}

// NewFileSource 返回按 mtime 轮询监听本地文件的 Source（不依赖 fsnotify）。
// path 为空、或 WithPollInterval 传入 <= 0 时返回错误（构造期报错，不忽略不钳制）。
func NewFileSource(path string, opts ...FileOption) (*FileSource, error)

func WithPollInterval(d time.Duration) FileOption // 轮询间隔，默认 1s；没有"0 = 关闭"语义，<= 0 非法
func WithOnError(fn func(error)) FileOption      // 出错时的额外回调；Warn 日志始终会记，监听不中断
func WithLogger(l *slog.Logger) FileOption        // 记 Warn 日志的 logger；未注入（nil）读 slog.Default()
// etcd / consul / k8s ConfigMap 各自实现 Source

// YAMLDecoder 返回把 YAML 原文解码为 T 的函数（未知键报错；值里的 ${VAR} 占位符按 §2 的规则展开）。
func YAMLDecoder[T any]() func([]byte) (T, error)

// WatchUnit 把"监听来源 + 解码 + 校验 + 替换"包成一个 orbit.Unit。
func WatchUnit[T any](s *Store[T], src Source, decode func([]byte) (T, error), validate func(T) error) *Watcher[T]
```

用法：

```go
store := config.NewStore(cfg) // 初始快照 = 静态加载结果

src, err := config.NewFileSource(path, config.WithOnError(func(err error) {
	metrics.ConfigErrors.Inc() // Warn 日志已由 FileSource 记录，这里只做指标
}))
if err != nil {
	return err
}
units = append(units, config.WatchUnit(store, src, config.YAMLDecoder[Config](), validate))

limiter := NewLimiter(store) // 签名暴露"这个组件受动态配置影响"

func (l *Limiter) Allow(ctx context.Context) bool {
	c := l.store.Get() // 每次处理取一次快照，整个过程用同一份
	return c.RateLimit > 0 && ...
}
```

### 五条规则

1. **签名可见**：静态传 `T`，动态传 `*Store[T]`。看一眼构造函数就知道组件是否受动态配置影响 —— 不看 tag、不看反射、不看文档。
2. **快照一致**：`Get()` 返回不可变值；一次请求/任务只取一次。彻底消除 lynx 点分 key 查找的"新旧 key 混合态"。
3. **pull 优先于 push**：`Get()` 永远最新。`OnChange` 只用于"必须立即反应"的场景（日志级别、限流阈值、特性开关），避免 lynx 那种"发了事件、谁监听谁生效"的隐式扇出。
4. **校验在替换前**：新快照必须通过与启动时相同的 `validate`，否则拒绝替换，**绝不半途生效**。读取、解析、校验失败时 `FileSource` 始终记一条 Warn 日志（`config: watch failed`），监听不中断；需要代码响应就再加 `WithOnError`。
5. **不可重建的依赖不支持热更新**：端口、DSN、broker 变了就是滚动重启。推荐模式是让应用自己优雅退出、交给编排器拉起新进程：

```go
store.OnChange(func(old, new Config) {
	if new.HTTPAddr != old.HTTPAddr {
		logger.Warn("listen addr changed, exiting for orchestrator restart")
		cancel() // 走完整优雅关停，比框架偷偷重建组件安全得多
	}
})
```

`WatchUnit` 返回的 `*Watcher[T]` 是普通 `Unit`：`Up` 阻塞监听，`Down` 是 no-op（监听随 `Up` 的 ctx 取消退出），由 `orbit.Run` 托管，不自带 goroutine 泄漏。

## 4. `ConfigUpdatedEvent` 怎么办

**不需要框架发。** 三个层次都是几行显式代码：

```go
// 观测 / 审计
store.OnChange(func(old, new Config) { logger.Info("config changed", "version", store.Version()) })
// 指标
store.OnChange(func(old, new Config) { metrics.ConfigReloads.Inc() })
// 业务联动（要发到消息后端就用闭包显式持有注入的 *messaging.Publisher 发送）
store.OnChange(func(old, new Config) { _ = configPublisher.MarshalAndPublish(ctx, new) })
```

为什么不用 lynx 的 `lynx.config.updated` 内置 topic：

1. 框架不该往业务总线灌事件（内核与消息底座解耦是硬规矩）。
2. 事件内容（整份配置？差异？脱敏？）是业务决策，不该由框架定。
3. 内置 topic 会让"谁在监听"变成不可推理的隐式扇出；而 `OnChange` 的监听者在代码里一目了然。
4. lynx 的 `config.updated` 走总线还会踩"总线已停 → 事件必丢"的时序坑；`OnChange` 是同步调用，不存在丢失。

## 5. 与 lynx 的对比

| lynx | orbit |
|---|---|
| 全局 `app.Config()` 点分 key 动态查找 | 静态 `T` / 动态 `*Store[T]`，签名可见 |
| viper `WatchConfig` + 键级覆盖 | `Source` 整份快照 + 校验后原子替换 |
| 读混合态（新旧 key 混合） | 快照不可变，一次处理用同一份 |
| `lynx.config.updated` 内置 topic | `Store.OnChange` 显式订阅，自己决定发不发总线 |
| 组件随时伸手要配置 | 构造函数注入 |
| 无法表达"这个变更需要重启" | 静态/动态在类型上区分；不可重建依赖用 `OnChange` 触发优雅退出 |

## 6. Non-goals

- **核心不感知配置**：`config` 在 `contrib/config`，内核 API 里没有任何配置概念。
- 不做键级增量合并：整份快照替换（增量合并是"读混合态"的另一个来源）。
- 不做"配置变更自动重建组件"：重建依赖树等于在进程内做滚动重启，风险远高于优雅退出 + 编排器重启。
- 不读 `os.Args`、不搜当前目录配置文件。
