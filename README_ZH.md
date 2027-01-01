# orbit

**面向 Go 服务的显式、有界生命周期监督。**

[![Go Reference](https://pkg.go.dev/badge/github.com/deeplooplabs/orbit.svg)](https://pkg.go.dev/github.com/deeplooplabs/orbit)
[![Go Version](https://img.shields.io/badge/Go-1.25%2B-00ADD8?logo=go)](https://go.dev/dl/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

[English](README.md) | **简体中文**

`orbit` 是一个用于并发运行服务组件并可预期地完成关停的 Go 库。用普通 Go 代码装配依赖，再把 `[]orbit.Unit` 交给 `orbit.Run`，即可获得显式的生命周期监督；不需要 DI 容器、全局应用状态或隐藏接线。

> **项目状态：** pre-v1（`v0.x`）。根模块与每个嵌套模块分别管理版本。核心模块要求 Go 1.25 或更高版本。

## 为什么选择 orbit？

- **普通 Go 组合：** 由 `main` 或 `run` 函数负责构造依赖和控制流程。
- **小型结构化契约：** `Unit` 负责运行与停止，`Closer` 负责释放被动资源。适配器满足契约即可，不必导入根包。
- **有界关停：** 摘流、停止和关闭是三个不同阶段，各自有可配置的时间预算；错误会聚合返回，而不是被悄悄丢弃。
- **显式健康与事件：** 健康状态单向流转，生命周期事件可通过带类型的 Topic 观察。
- **按需集成：** 根模块没有第三方依赖；仅为服务实际使用的能力安装可选模块。

## 安装

安装核心模块：

```bash
go get github.com/deeplooplabs/orbit@latest
```

按需单独安装可选模块，例如：

```bash
go get github.com/deeplooplabs/orbit/contrib/web@latest
go get github.com/deeplooplabs/orbit/contrib/builtin@latest
```

每个嵌套 Go module 都有自己的版本 tag。锁定旧版本时，应使用对应模块的版本，不要假设它与根模块共用 tag。仓库内的 workspace 规则见[贡献与开发](CONTRIBUTING_ZH.md#多模块仓库)。

## 快速开始

`Unit` 提供 `Up` 与 `Down` 方法。`Run` 并发启动各个 Unit，默认处理终止信号，并协调关停。

```go
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/deeplooplabs/orbit"
)

type service struct{}

func (service) Up(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func (service) Down(context.Context) error { return nil }

func main() {
	if err := orbit.Run(context.Background(), []orbit.Unit{service{}}); err != nil {
		slog.Error("service stopped with an error", "err", err)
		os.Exit(1)
	}
}
```

需要 HTTP 服务、健康探针、中间件和优雅摘流时，请看 [`web` 示例](_examples/web/README.md)。想让 starter 按 `orbit:` 配置段把日志器、探针、HTTP 服务和数据库连接池建好、省掉逐个手工接线，请看 [`start` 示例](_examples/start/README.md)。

## 生命周期概览

1. `orbit.Run` 并发启动每个 `Unit.Up`。
2. `Up` 返回非 nil 错误或发生 panic 会触发关停。单个 Unit 返回 `nil` 不会停止其他 Unit；只有全部 `Up` 都返回 `nil`，才会自然进入关停。
3. 优雅关停和自然完成时，已配置的摘流动作会在取消 work context 前执行；异常失败触发的关停会跳过摘流。通过 `WithHealth` 接入的健康注册表会切换为 `Draining`。
4. `Run` 取消 work context，并在共享停止预算内并发调用每个 Unit 的 `Down`。
5. 已注册的 `Closer` 在共享关闭预算内按注册逆序（LIFO）串行调用。
6. Unit 运行失败以及停止、关闭阶段的错误会通过 `errors.Join` 聚合返回。摘流函数错误只记日志，不改变 `Run` 的返回值。

时间预算限制的是 `Run` 的等待时间；如果组件忽略 context，框架无法强制终止它的 goroutine。实现组件时，应确保 `Up` 和 `Down` 可以并发交错，并且每个资源只在一个位置执行清理。完整契约见[核心设计](docs/DESIGN.md)。

## 模块

每个含 `go.mod` 的目录都是独立模块。根模块保持无依赖；可选模块把集成依赖隔离在不使用它们的应用之外。

| 范围 | 模块与包 |
|---|---|
| 核心 | `orbit`、`orbittest` |
| 标准库优先的扩展 | `contrib/builtin`、`contrib/web`（含 `web/client`：opt-in 重试/熔断的 HTTP 客户端）、`contrib/messaging`、`contrib/registry`、`contrib/cluster`、`contrib/sql` |
| 可选集成 | `contrib/config`、`contrib/grpc`（含 `grpc/client`：opt-in 的 unary 重试/熔断 interceptor）、`contrib/messaging/kafka`、`contrib/messaging/topicbridge`、`contrib/registry/redis`、`contrib/schedule`、`contrib/log/zap`、`contrib/log/zerolog` |
| 装配层 | `contrib/start`（`Bootstrap` 与 starter 契约）、`contrib/web/starter`、`contrib/sql/starter`、`contrib/messaging/kafka/starter`；应用只声明要用哪些 starter，绝不隐式生效 |
| OpenTelemetry | `contrib/telemetry`、`contrib/web/otel`、`contrib/grpc/otel`、`contrib/sql/otel`、`contrib/messaging/otel`；`contrib/telemetry/slog` 是 telemetry 模块中的包 |

装配层是"手工写装配代码"之外的可选替代，不是容器，也不是凌驾于 `orbit.Run` 之上的框架：应用只声明要用哪些 starter，装配层按类型找到各自的配置段并代为构造，`Bootstrap` 再把 unit、健康检查和 closer 交给 `orbit.Run`。它可以与 [Wire](https://github.com/google/wire) 配合，而 orbit 自己不 import Wire。

Telemetry 模块显式配置 trace、metric 和 log provider；不会安装 OpenTelemetry 全局 provider，也不会从环境变量读取 exporter 设置。详见[可观测性示例](_examples/observability/README.md)和[telemetry 包说明](contrib/telemetry/README.md)。

客户端韧性严格 opt-in：不配置策略就不重试、不熔断；HTTP 请求与 unary RPC 还必须由调用方用 `client.RetrySafe` 显式标记可安全重放。两个包都返回或包装标准库类型（`*http.Client`、`grpc.NewClient` + interceptor），不接管连接生命周期。

## 示例

[`_examples/`](_examples/) 下包含 11 个可独立运行的 Go module：

| 示例 | 内容 |
|---|---|
| [`web`](_examples/web/) | HTTP 服务、探针、中间件、配置与优雅摘流 |
| [`lifecycle`](_examples/lifecycle/) | Unit 自然完成、失败处理与关停行为 |
| [`messaging`](_examples/messaging/) | 内存消息、重试、死信处理与顺序控制 |
| [`messaging-kafka`](_examples/messaging-kafka/) | Kafka 生产消费与位点处理 |
| [`clean-arch`](_examples/clean-arch/) | 生产形态 Golden Path：DDD/Clean 分层 + 装配层（`Bootstrap` 进 Wire 依赖图）；HTTP API、PostgreSQL 事务性 outbox、Kafka 消费 |
| [`start`](_examples/start/) | 装配层：日志、探针、HTTP、具名数据库连接池的 starter，手工装配与 `Bootstrap` 进 Wire 图两种形态 |
| [`schedule`](_examples/schedule/) | 定时任务与基于可控时钟的确定性测试 |
| [`ha`](_examples/ha/) | 服务注册与 leader election 模式 |
| [`grpc`](_examples/grpc/) | gRPC 服务生命周期、优雅停止与 opt-in 客户端韧性 |
| [`observability`](_examples/observability/) | OpenTelemetry provider、生命周期事件与埋点适配器 |
| [`testing`](_examples/testing/) | 生命周期测试辅助工具与测试模式 |

运行方式见[示例索引](_examples/README.md)。

## 文档

- [开发者使用指南](docs/USAGE_ZH.md)：服务装配、HTTP 与健康检查、starter、关停、可观测性和测试；[English](docs/USAGE.md)。
- [核心设计](docs/DESIGN.md)：生命周期契约、关停模型与包边界。
- [配置](docs/CONFIG.md)：静态加载与动态配置。
- [消息模型](docs/MESSAGING.md)：消息契约、确认、重试与驱动。
- [从 lynx 迁移](docs/MIGRATION.md)：API 映射与迁移方式。
- [API 参考](https://pkg.go.dev/github.com/deeplooplabs/orbit)：Go 包文档。
- [Contributing and development](CONTRIBUTING.md) / [贡献与开发](CONTRIBUTING_ZH.md)。

部分深入设计文档目前仅提供中文版本。

## 测试

这是一个多模块仓库。在根目录执行 `go test ./...` 不会覆盖嵌套模块和示例。`mise.toml` 固定 Go 1.25.0，并提供以下根目录任务：

```bash
mise install
mise run test
mise run test-race
```

Docker 支持的 Kafka 集成测试见 [`CONTRIBUTING_ZH.md`](CONTRIBUTING_ZH.md#kafka-集成测试)。Windows 用户可通过 Git Bash 或 WSL 运行这些 Bash 脚本。

## 参与贡献

欢迎提交问题报告、文档改进和 Pull Request。修改代码或新增模块前，请阅读[贡献与开发指南](CONTRIBUTING_ZH.md)，其中说明了仓库测试命令、模块边界和提交前检查项。

## 许可证

Copyright © 2026 The orbit Authors。

本项目采用 [Apache License, Version 2.0](LICENSE)。除适用法律要求或书面同意外，按该许可证分发的软件均按“原样”（AS IS）提供，不附带任何形式的保证或条件。适用的权利与限制以许可证原文为准。
