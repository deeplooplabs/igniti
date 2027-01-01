# 参与 orbit 开发

感谢你考虑为项目贡献。欢迎提交问题报告、代码、测试和文档改进。本指南说明仓库本地开发与评审约定；它不额外设立 CLA 或其他独立的贡献流程。

- [开发环境](#开发环境)
- [仓库结构](#仓库结构)
- [构建与测试](#构建与测试)
- [文档](#文档)
- [设计与模块边界](#设计与模块边界)
- [starter 与装配层](#starter-与装配层)
- [Wire 生成代码](#wire-生成代码)
- [提交变更](#提交变更)
- [许可证](#许可证)

## 开发环境

所需工具：

- mise：安装 `mise.toml` 固定的 Go 版本，并提供项目常用任务。
- Bash。Windows 用户可使用 Git Bash 或 WSL。
- 仅运行真实 Kafka 集成测试时需要 Docker。

克隆仓库，并从根目录或某个独立模块目录开始工作：

```bash
git clone https://github.com/deeplooplabs/orbit.git
cd orbit
mise install
```

`mise install` 会为本仓库安装 Go 1.25.0。根目录的 `go.work` 用于本地联调仓库内模块，不会改变下游用户的模块依赖要求。

## 仓库结构

| 路径 | 用途 |
|---|---|
| `*.go`、`go.mod` | 无第三方依赖的核心模块 |
| `contrib/` | 可选、独立版本的模块与适配器 |
| `_examples/` | 可运行示例；每个示例都是独立 Go module |
| `docs/` | 应用使用指南、设计参考与功能文档 |
| `scripts/test.sh` | 发现并测试所有 Go module，再执行适用的独立构建检查 |
| `scripts/doc-check.sh` | 检查文档中引用的项目导出符号 |
| `scripts/kafka-it.sh` | 使用 Docker 管理的 broker 运行 Kafka 集成测试 |

## 构建与测试

在仓库根目录运行全库测试任务：

```bash
mise run test
```

该任务会调用 `scripts/test.sh`：发现所有含 `go.mod` 的目录，检查它们是否列在根 workspace 中，在每个模块内运行 `go test ./...`，并对可脱离本地未发布模块构建的模块执行 `GOWORK=off go build`。某个模块失败不会中断整轮测试，脚本会在最后汇总结果。

在条件允许时，尤其是涉及并发或生命周期的改动，请同时运行竞态检测：

```bash
mise run test-race
```

只在仓库根目录执行 `go test ./...` 不能替代该脚本：Go 不会跨越嵌套 module 边界，也会忽略名称以下划线开头的目录。

### Kafka 集成测试

真实 Kafka 集成测试需要 Docker。辅助脚本会在需要时启动单节点 Apache Kafka 3.8.1 KRaft 容器，等待端口就绪，运行集成测试，并在退出时删除由脚本创建的容器：

```bash
mise run kafka-it-race
```

不运行竞态检测时，使用 `mise run kafka-it`。

可通过 `KAFKA_IT_PORT` 修改宿主机端口（默认 `19092`）。设置 `KAFKA_IT_KEEP=1` 可在测试结束后保留脚本创建的容器。如果脚本预期名称的容器已在运行，则会复用它。

### 文档检查

修改包含 API 引用的 Markdown 后，运行文档符号检查：

```bash
mise run doc-check
```

脚本还会检查默认文档集合。它验证部分反引号中的项目符号引用，但不会检查 Markdown 链接、正文事实或代码示例；这些内容仍需单独复核。

## 文档

保持顶层两份 README 的范围和事实陈述一致。用户可见行为或安装步骤改变时，请同时更新 `README.md` 与 `README_ZH.md`。应用装配或接入方式改变时，请同步更新 `docs/USAGE.md` 与 `docs/USAGE_ZH.md`；仓库工作流程改变时，也请保持中英文贡献指南同步。

`docs/` 下较深入的设计参考目前主要以中文维护。若改动改变了已记录的契约或设计决议，请更新相应文档；历史决议记录不应替代当前 API 文档。

## 设计与模块边界

- **保持根模块精简。** 根模块没有第三方依赖，也不导入 `net`、`net/http` 或 `encoding/json`。可选集成应放入独立的 `contrib` 模块。
- **保持接线显式。** 不增加全局可变状态、隐式环境变量或命令行读取、基于接口断言的自动注册，也不修改标准库的全局 logger。依赖应由普通 Go 代码构造并显式传入。starter 遵守同一条规则：由应用在 `start.With` 里声明要用哪些（用 Wire 时经 starter 的 `Provide`），starter 绝不自己启用自己。
- **保持生命周期安全。** `Unit` 必须能应对 `Up` 与 `Down` 并发执行。资源清理只放在一个位置，不要在 `Up` 的取消分支和 `Down` 中重复关闭同一资源。
- **把 context 与预算当作契约。** 组件的关停路径应遵守收到的 context。框架超时限制等待时间，但无法强制终止忽略取消的 goroutine。
- **优先确定性测试。** 若仓库的 fake clock 或生命周期测试辅助工具能直接表达行为，就避免依赖定时 sleep。
- **使用 `gofmt` 格式化 Go 代码。** 行为改变时添加或更新测试，并让公开 API 文档与导出行为保持一致。

### 多模块仓库

每个含 `go.mod` 的目录都是独立 Go module，模块路径必须与目录路径一致。新增模块时：

1. 将其目录加入根 `go.work` 的 `use` 列表。
2. 不要在 `go.mod` 中加入 `replace` 指令。本地联调尚未发布的模块所需的版本化替换，只能放在根 `go.work`。
3. 只声明模块实际需要的依赖；核心模块不引入第三方依赖。
4. 确认仓库测试脚本能够发现并测试该模块。
5. 如果该模块要发布，把它加入 `scripts/tag-modules.sh` 的 `modules` 列表，并保持列表按依赖顺序排列。
6. 如果该模块 `require` 了尚无发行 tag 的兄弟模块，在根 `go.work` 里加上对应的按版本 `replace`；测试脚本会随之跳过对该模块的 `GOWORK=off` 独立构建检查。兄弟模块打上 tag 之前，`go mod tidy` 解析不了它 `require` 的本地版本：这段时间手工维护 `go.mod`，tag 打完后补一次 `go mod tidy`。

各模块分别发布版本。新增或调整对仓库其他模块的依赖时，可能还需要更新 workspace 中的本地替换规则以便联调。详见 [README.md 的安装说明](README.md#install)。

核心与 contrib 可发布模块的统一 tag 使用 `mise run tag-modules -- X.Y.Z`；请在干净提交推送到对应 upstream 后运行。追加 `--dry-run` 可预览标签。`_examples/` 下的独立演示模块不打发行 tag。

### starter 与装配层

`contrib/start` 定义了"怎样按配置把一个服务装配起来"：一个 `Bootstrap` 与 `Starter` 契约。具体的 starter 放在它所装配的那个模块里。新增 starter 时：

- 放在 `<module>/starter` 下的独立 module 里，`require` 本模块与 `contrib/start`。只使用基础模块的应用不应该把装配层带进模块图。
- 定义成包级变量 `var Starter = start.NewStarter(name, new, (*Product).Build)`。构造函数只存配置。校验与 I/O（开连接池、监听端口）都放在 `Build` 里；`Build` 在 `start.New`（或 `Starter.Enable`）里同步执行，要遵守收到的 context。资源一建好就用 `Builder.Closer` 登记，不要自己回滚：回滚只有 `Abort` 一个入口。
- 提供 `Provide(b, …)` 函数，让 starter 能进 Wire 依赖图：它调用 `Starter.Enable` 并返回产物；根 handler 这类业务产物经 `Starter.With` 带入。
- 配置段是带 `yaml` tag 的普通 struct，或以名字为键、值为 struct 的映射，放在应用配置结构体里合适的位置即可：装配层**按类型**找到它，所以它必须恰好出现一次。map 字段（例如具名数据库、Kafka 的 topic）无法通过 `env` tag 覆盖。
- 测试要覆盖 `Build` 失败路径、相对其他 starter 的关闭顺序，以及在 `Build` 之前使用句柄时返回的错误。
- 产物在 `Build` 之后由应用补齐的 starter（`kafkastarter` 在 `start.New` 与 `Run` 之间给每个订阅端点挂 handler），这部分完整性不要放在 `Build` 里核对：登记一个 unit，在它的 `Up` 里核对，缺口在启动时失败并写出缺的是谁。

[`_examples/start/internal/ops`](_examples/start/internal/ops/ops.go) 是一个连注释不到一百行的手写 starter。[核心设计](docs/DESIGN.md) §16 是规范性参考。

### Wire 生成代码

Wire 生成的注入器（`wire_gen.go`）要提交。在示例的 `go.mod` 里把 `github.com/google/wire/cmd/wire` 声明为 `tool`，用 `go tool wire ./...` 重新生成。不要用 `go generate`：生成物里的指令带 `-mod=mod`，Go 在 workspace 模式下会拒绝它。提交前用 `go tool wire diff ./...` 确认生成物与注入器一致。

## 提交变更

发起 Pull Request 前：

- 在说明中写清问题与预期行为。
- 为代码改动补充或更新测试；用户可见改动同步更新文档。
- 运行上面的相关检查，并准确说明哪些命令通过或跳过。
- 尽量不要混入无关的格式化或重构。

问题咨询或可复现的 Bug 请提交到 [GitHub Issues](https://github.com/deeplooplabs/orbit/issues)。有意提交并纳入项目的贡献，除非贡献者明确另行声明，否则按 [LICENSE](LICENSE) 第 5 节及 Apache License 2.0 处理。

## 许可证

贡献内容受 Apache License, Version 2.0 条款约束。详见 [LICENSE](LICENSE)。
