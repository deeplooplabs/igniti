# http：HTTP 微服务 + 探针 + 摘流优雅关停 + 独立运维端口

演示一个生产形态 HTTP 服务的完整 ignite 装配，零黑魔法、显式接线。

## 运行

在本目录（或仓库任意子目录，自动识别根目录 `go.work`）执行：

```bash
# 只用代码默认值（127.0.0.1:18080 / 127.0.0.1:19091）
go run .

# 指定配置文件（优先级：代码默认值 < config.yaml < 环境变量）
CONFIG_FILE=config.yaml go run .
# Windows PowerShell:
# $env:CONFIG_FILE="config.yaml"; go run .

# 环境变量覆盖（env tag 写完整变量名）
EX_HTTP_ADDR=127.0.0.1:8081 go run .
```

## 验证

另开终端：

```bash
curl http://127.0.0.1:18080/hello
curl http://127.0.0.1:18080/healthz/live     # 存活探针：恒 200（不查业务依赖）
curl http://127.0.0.1:18080/healthz/ready    # 就绪探针：Running 且 store 检查通过才 200

# 运维端口（与业务端口隔离，不对外暴露）
curl http://127.0.0.1:19091/version
curl "http://127.0.0.1:19091/loglevel?level=debug" -X PUT
curl http://127.0.0.1:19091/loglevel
curl "http://127.0.0.1:19091/debug/pprof/goroutine?debug=1" | head -20
```

然后按 `Ctrl+C`（或 `kill -TERM <pid>`）观察关停日志顺序：

1. `Health` 立刻进入 `StateDraining`：`/healthz/ready` 立即变 `503 {"status":"draining"}`（摘流期间 LB 不再派发新流量）。
2. 执行 `WithDrain` 函数（模拟注销注册中心）并等待 `drain_timeout` 传播窗口。
3. 停止阶段取消 `workCtx`，并发调用各 HTTP Unit 的 `Shutdown`（停止接新连接、等在途请求处理完，受 `ShutdownTimeout` 预算约束）。
4. 最后进入关资源阶段（`EventAppClosing`）才 `WithClosers` 关闭 `store`（模拟 DB 连接池）——保证在途请求收尾时仍能查库。

## 关键点

- **提前 `net.Listen`**：端口被占用在 `main` 装配阶段就同步报错退出，不会启动一半再挂；`ln.Addr()` 立即可知。本目录测试因此可以用 `127.0.0.1:0` 免端口冲突。
- **不用 `http.DefaultServeMux`**：`net/http/pprof` 的 `init()` 会往 `DefaultServeMux` 注册路由，暴露它会把 pprof 泄到公网。`contrib/basics/debug` 内部使用独立 `ServeMux`，直接作为 `Handler` 传给 `http.Server`。
- **信号显式声明**：`ignite.WithSignals(os.Interrupt, syscall.SIGTERM)`。内核默认也是这两个信号；显式 `WithSignals()`（空参）则关闭信号监听。
- **配置不做暗管**：`CONFIG_FILE` 由 `main` 显式读取后传给 `config.WithFile`，框架自己不读 `os.Args`、不搜当前目录。

## 测试

```bash
go test -race ./...
```
