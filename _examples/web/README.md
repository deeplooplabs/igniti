# web：HTTP 微服务 + contrib/web 中间件链 + contrib/builtin/log 日志接线

演示一个生产形态 HTTP 服务的完整 igniti 装配，零黑魔法、显式接线：业务端口用 `contrib/web`（请求 ID、访问日志、panic 恢复、请求体上限、请求超时、JSON 与 Problem 响应、探针挂载），日志用 `contrib/builtin/log`（JSON handler、动态级别、关停刷出）。

## 运行

在本目录（或仓库任意子目录，自动识别根目录 `go.work`）执行：

```bash
# 只用代码默认值（127.0.0.1:18080 / 127.0.0.1:19091）
go run .

# 指定配置文件（优先级：代码默认值 < config.yaml < 环境变量）
CONFIG_FILE=config.yaml go run .
# Windows PowerShell:
# $env:CONFIG_FILE="config.yaml"; go run .

# YAML 值里的占位符（文件引用变量）：config.yaml 的 greeting 写的是 "hello from ${EX_GREETING_SOURCE:-config.yaml}"
CONFIG_FILE=config.yaml EX_GREETING_SOURCE=staging go run .   # /hello → {"message":"hello from staging"}

# 环境变量覆盖（env tag 写完整变量名，没有配置文件也能用）
EX_HTTP_ADDR=127.0.0.1:8081 go run .
```

## 端口与端点

| 端口 | 端点 | 说明 |
|---|---|---|
| 业务 `18080` | `GET /hello` | 返回 `{"message": "<greeting>"}`，响应头带 `X-Request-Id` |
| 业务 `18080` | `POST /echo` | 请求体 `{"name": "..."}`，严格解码（未知字段 400、超 1MiB 413），返回 `{"message": "<greeting>, <name>"}` |
| 业务 `18080` | `GET /healthz/live` | 存活探针：恒 200（不查业务依赖） |
| 业务 `18080` | `GET /healthz/ready` | 就绪探针：Running 且 store 检查通过才 200 |
| 运维 `19091` | `GET /version`、`PUT/GET /loglevel`、`/debug/pprof/*` | 与业务流量隔离；`/loglevel` 直接改业务 logger 的 `LevelVar` |

## 验证

另开终端：

```bash
curl -i http://127.0.0.1:18080/hello            # 观察响应头 X-Request-Id
curl http://127.0.0.1:18080/healthz/live        # 存活探针：恒 200（不查业务依赖）
curl http://127.0.0.1:18080/healthz/ready       # 就绪探针：Running 且 store 检查通过才 200

curl http://127.0.0.1:18080/echo -X POST \
  -H 'Content-Type: application/json' \
  -d '{"name":"gopher"}'
# {"message":"hello from config.yaml, gopher"}

# 未知字段被 web.Decode 严格拒绝 → 400 Problem JSON
curl -i http://127.0.0.1:18080/echo -X POST -H 'Content-Type: application/json' -d '{"name":"x","extra":1}'

# 运维端口（与业务端口隔离，不对外暴露）
curl http://127.0.0.1:19091/version
curl "http://127.0.0.1:19091/loglevel?level=debug" -X PUT
curl http://127.0.0.1:19091/loglevel
curl "http://127.0.0.1:19091/debug/pprof/goroutine?debug=1" | head -20
```

日志是 stderr 上的 JSON（`ignitilog.StdlibJSON`）：每条请求完成后有一条 `web: request` 访问日志（method / path / status / bytes / duration / request_id）。改过 `/loglevel` 后再 `Ctrl+C` 可看到 Debug 级生命周期事件。

然后按 `Ctrl+C`（或 `kill -TERM <pid>`）观察关停日志顺序：

1. `Health` 立刻进入 `StateDraining`：`/healthz/ready` 立即变 `503 {"status":"draining"}`（摘流期间 LB 不再派发新流量）。
2. 执行 `WithDrain` 函数（模拟注销注册中心）并等待 `drain_timeout` 传播窗口。
3. 停止阶段取消 `workCtx`，并发调用各 HTTP Unit 的 `Shutdown`（停止接新连接、等在途请求处理完，受 `ShutdownTimeout` 预算约束）。
4. 最后进入关资源阶段（生命周期 Topic `app.closing`）按 LIFO 关闭 `WithClosers`：代码先注册日志刷出、再注册 `store`，逆序执行即 **store 先关、日志刷出最后**（store 的 `Close` 会写日志，刷出必须在其之后，换带缓冲的 Writer 也不丢日志）。

## 关键点

- **提前 `net.Listen`**：端口被占用在 `main` 装配阶段就同步报错退出，不会启动一半再挂；`ln.Addr()` 立即可知。本目录测试因此可以用 `127.0.0.1:0` 免端口冲突。
- **`web.NewServer` 带安全默认值**：`ReadHeaderTimeout` / `IdleTimeout` 默认开启，示例显式 `web.WithReadHeaderTimeout(5s)`；两个 server（业务与运维）都经它构造。运维 mux 不套 `web.Timeout`（pprof 的 trace 是流式响应，Timeout 会缓冲整个响应）。
- **不用 `http.DefaultServeMux`**：`net/http/pprof` 的 `init()` 会往 `DefaultServeMux` 注册路由，暴露它会把 pprof 泄到公网。`contrib/builtin/debug` 内部使用独立 `ServeMux`，直接作为 `Handler` 传给 `http.Server`。
- **信号显式声明**：`igniti.WithSignals(os.Interrupt, syscall.SIGTERM)`。内核默认也是这两个信号；显式 `WithSignals()`（空参）则关闭信号监听。
- **配置不做暗管**：`CONFIG_FILE` 由 `main` 显式读取后传给 `config.WithFile`，框架自己不读 `os.Args`、不搜当前目录。

## 测试

```bash
go test -race ./...
```
