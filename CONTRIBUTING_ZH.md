# 参与 igniti 开发

感谢你考虑为项目贡献。欢迎提交问题报告、代码、测试和文档改进。本指南说明仓库本地开发与评审约定；它不额外设立 CLA 或其他独立的贡献流程。

- [开发环境](#开发环境)
- [仓库结构](#仓库结构)
- [构建与测试](#构建与测试)
- [文档](#文档)
- [设计与模块边界](#设计与模块边界)
- [提交变更](#提交变更)
- [许可证](#许可证)

## 开发环境

所需工具：

- mise：安装 `mise.toml` 固定的 Go 版本，并提供项目常用任务。
- Bash。Windows 用户可使用 Git Bash 或 WSL。
- 仅运行真实 Kafka 集成测试时需要 Docker。

克隆仓库，并从根目录或某个独立模块目录开始工作：

```bash
git clone https://github.com/deeplooplabs/igniti.git
cd igniti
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
- **保持接线显式。** 不增加全局可变状态、隐式环境变量或命令行读取、基于接口断言的自动注册，也不修改标准库的全局 logger。依赖应由普通 Go 代码构造并显式传入。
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

各模块分别发布版本。新增或调整对仓库其他模块的依赖时，可能还需要更新 workspace 中的本地替换规则以便联调。详见 [README.md 的安装说明](README.md#install)。

核心与 contrib 可发布模块的统一 tag 使用 `mise run tag-modules -- X.Y.Z`；请在干净提交推送到对应 upstream 后运行。追加 `--dry-run` 可预览标签。`_examples/` 下的独立演示模块不打发行 tag。

## 提交变更

发起 Pull Request 前：

- 在说明中写清问题与预期行为。
- 为代码改动补充或更新测试；用户可见改动同步更新文档。
- 运行上面的相关检查，并准确说明哪些命令通过或跳过。
- 尽量不要混入无关的格式化或重构。

问题咨询或可复现的 Bug 请提交到 [GitHub Issues](https://github.com/deeplooplabs/igniti/issues)。有意提交并纳入项目的贡献，除非贡献者明确另行声明，否则按 [LICENSE](LICENSE) 第 5 节及 Apache License 2.0 处理。

## 许可证

贡献内容受 Apache License, Version 2.0 条款约束。详见 [LICENSE](LICENSE)。
