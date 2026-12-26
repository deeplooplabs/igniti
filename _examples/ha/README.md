# ha：服务注册 + 摘流注销 + Leader 选举单活（故障切换不双跑）

演示常见高可用后台服务的完整结构：多个节点都注册到注册中心接普通业务，但**只有抢到 leader 租约的节点执行单活后台任务**；某节点优雅下线时先摘流注销、再结束当前任期并释放租约，其他节点随后接管。

## 运行

```bash
go run .
```

`main.go` 在单进程内启动 **两个独立的 `igniti.Run`**（`node-a` 与 `node-b`，共享内存注册中心与内存选主器），自动演示一遍：

1. 两节点注册到 `order-service`；其中一个抢到租约开始每 500ms 执行 `leader-only job`，另一个待命（待命节点也在注册中心里）；
2. 选出首任 leader 后稳定运行 2s（日志打印当前 leader 名字）；
3. 动态停掉【当前真正的 leader】节点（不预设谁一定先抢到）：注销注册中心、停止心跳、等待 `DrainTimeout` 传播窗口、结束当前任期、释放租约，然后完整退出该节点的 `igniti.Run`；接下来 4s 观察另一个节点接管成为唯一 leader；
4. 收尾：停掉剩余节点，最后查询注册中心打印 `最终注册中心剩余实例数: 0`。

中途随时按 `Ctrl+C` 也会立即触发两个节点的优雅摘流退出（信号统一在 `main` 捕获一次，各内层 `runNode` 都用 `WithSignals()` 关闭信号监听）。

## 核心设计点

1. **注册与摘流的正确时机**：
   - `Registrar` 是 `Unit`（`Run` 里 `Register` + 心跳，`Shutdown` 里 `Deregister`）。
   - `Deregister` 显式挂到 `igniti.WithDrain(reg.Deregister)`：停机第 2 阶段就先注销并**立即停止心跳续期**（`Deregister` 内部关闭 `stopHB`），配合 `WithDrainTimeout` 等待上游服务发现缓存传播。**此时第 3 阶段还没开始，你的 worker / HTTP 请求处理仍在正常跑**，不会把在途流量一刀切断。
   - `Deregister` 本身是幂等的，随后 `Registrar.Shutdown` 再调一次不会重复报错。
2. **`TermFunc` 每次新建内部组件，不跨任期复用**：
   - `cluster.Singleton` 的 `term` 参数是 `func(ctx context.Context) error`（`TermFunc`），不是 Service 对象。每次抢到租约重新调用一次，`done`/`cancel` 等状态都在栈帧局部。
   - 示例在 `term` 内新建 `schedule.New(...)`（选项非法时返回 error）并直接调用 `leaderSched.Run(termCtx)`，天然满足 `TermFunc` 契约（ctx 取消 → 停止调度并等在途任务收尾 → 返回 nil）。
3. **绝不双跑的保证在 `Singleton` 里**：
   - 租约丢失或外部停机时，`Singleton` 先取消 `termCtx`，然后**阻塞等待 `termFunc` 返回（join）**，之后才释放租约并尝试下一次竞选。因此上一个任期没退出干净，绝不会开启下一个任期。
4. **内存后端的边界（诚实说明）**：
   - `registry.Memory` 与 `cluster.MemoryElector` 只在**同一进程内存里**共享状态，所以本示例把两个 `igniti.Run` 放在同一进程才能互相发现/选主。
   - 生产跨进程部署时，`runNode` **一行都不用改**，把 `NodeDeps.Registry` / `NodeDeps.Elector` 换成实现 `registry.Backend` 与 `cluster.Elector` 接口的分布式后端（如 etcd、Consul、Redis 驱动），每个进程独立跑自己的 `igniti.Run` 即可。

## 测试

`go test -race -v ./...`（`ha_test.go`）：

- 动态识别首个抢到 leader 的节点（不赌谁先启动），取消该节点 ctx 触发完整优雅下线；
- 验证它下线后注册中心只剩 1 个实例，另一个节点随后接管 leader；
- 用 `OnTerm` 记录的任期区间做两两相交检查 + 并发峰值断言，**证明全程没有任何两个任期双跑**；
- 验证两个节点都退出后注册中心实例数为 **0**。

```bash
go test -race -v ./...
```
