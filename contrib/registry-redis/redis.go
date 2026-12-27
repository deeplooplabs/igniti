// Package registryredis 提供服务注册发现的 Redis 生产后端：*Client 同时实现
// registry.Backend 与 registry.Discovery。存储模型（全部键携带 key_prefix
// 前缀，默认 igniti/registry/）：
//
//	instance/{service}/{id}  JSON 编码的 registry.Instance，TTL = ttl
//	                          （键过期即下线，崩溃实例无需人工清理）
//	service/{service}        实例 ID 的 SET（索引）；过期成员由读路径惰性 SREM
//	events/{service}         Pub/Sub 频道，Register/Deregister 后发一条通知
//
// Heartbeat 经 Lua 脚本 PEXPIRE 续命，实例键已过期时返回
// registry.ErrNotRegistered（与 Consul TTL check 失败同语义：Registrar 的心跳
// 循环只续命不重注册，持续失败按 Registrar 的心跳致命策略暴露）。
// Watch 复用 registry.WatcherBase 推送骨架：订阅服务频道，事件消息或兜底
// tick（默认 15s）触发重拉全量快照 Push（缓冲 1 最新替换，快速变更合并），
// 兜底 tick 覆盖 Pub/Sub 的两个盲区——键静默过期不发事件、订阅断线丢消息。
//
// 连接生命周期归调用方：New 注入的 redis.UniversalClient 由调用方自行关闭，
// Client.Close 只停止自己开的 watch 会话（messageloop 的三层显式 teardown
// 依赖该契约）。多套应用共享同一 Redis 时应配置不同 key_prefix，避免目录
// 互相污染。
//
// 导入建议：import registryredis "github.com/deeplooplabs/igniti/contrib/registry-redis"
package registryredis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/deeplooplabs/igniti/contrib/registry"
)

const (
	// defaultKeyPrefix 是键与频道的命名空间前缀。多套应用共享同一 Redis 时
	// 应配置不同 key_prefix，避免目录互相污染。
	defaultKeyPrefix = "igniti/registry/"
	// defaultTTL 是实例键的 TTL。必须大于 Registrar 的心跳间隔
	// （registry.WithHeartbeatInterval），否则键在两次心跳之间过期，
	// 实例在目录里持续闪断。
	defaultTTL = 30 * time.Second
	// defaultWatchFallbackInterval 是 Watch 兜底重拉间隔。间隔内 Pub/Sub
	// 推送失效（键过期 / 订阅断线）时，变更感知延迟不超过该值。
	defaultWatchFallbackInterval = 15 * time.Second
	// watchQueryTimeout 是 Watcher 单次重拉快照的超时预算。
	watchQueryTimeout = 3 * time.Second
)

// expireScript 条件续命：键存在则 PEXPIRE 返回 1，否则返回 0（实例已下线）。
// 用 PEXPIRE 而非 EXPIRE：测试与紧凑配置会用亚秒级 TTL。
const expireScript = `if redis.call("PEXPIRE", KEYS[1], ARGV[1]) == 1 then return 1 else return 0 end`

// 事件载荷仅用于排障（op:id）；Watcher 收到消息后重拉全量快照，不解析载荷。
const (
	eventRegister   = "register"
	eventDeregister = "deregister"
)

// Option 配置 Client 的构造行为（函数式选项）。
type Option func(*Client)

// WithKeyPrefix 设置键与频道的前缀（默认 igniti/registry/）。空串忽略。
func WithKeyPrefix(prefix string) Option {
	return func(c *Client) {
		if prefix != "" {
			c.keyPrefix = prefix
		}
	}
}

// WithTTL 设置实例键的 TTL（默认 30s）。必须大于 Registrar 的心跳间隔
// （registry.WithHeartbeatInterval），否则键在两次心跳之间过期，实例在
// 目录里持续闪断。非正值忽略。
func WithTTL(ttl time.Duration) Option {
	return func(c *Client) {
		if ttl > 0 {
			c.ttl = ttl
		}
	}
}

// WithWatchFallbackInterval 设置 Watch 兜底重拉间隔（默认 15s）。间隔内
// Pub/Sub 推送失效（键过期 / 订阅断线）时，变更感知延迟不超过该值。
// 非正值忽略。
func WithWatchFallbackInterval(d time.Duration) Option {
	return func(c *Client) {
		if d > 0 {
			c.watchFallback = d
		}
	}
}

// WithLogger 注入内部日志（快照解码失败、惰性清理失败等 Warn）。
// 缺省回退 slog.Default()（绝不修改全局）。
func WithLogger(l *slog.Logger) Option {
	return func(c *Client) {
		if l != nil {
			c.logger = l
		}
	}
}

// Client 是 Redis 后端，同时实现 registry.Backend 与 registry.Discovery。
type Client struct {
	// rdb 需要命令 + 订阅两种能力（Watch 走 Pub/Sub）：*redis.Client /
	// *redis.ClusterClient / *redis.UniversalClient（Sentinel）均满足。
	// 连接生命周期归调用方：Close 不关闭 rdb。不可为 nil。
	rdb redis.UniversalClient

	logger        *slog.Logger
	keyPrefix     string
	ttl           time.Duration
	watchFallback time.Duration

	mu       sync.Mutex
	closed   bool
	watchers map[*watcher]struct{}
}

var (
	_ registry.Backend   = (*Client)(nil)
	_ registry.Discovery = (*Client)(nil)
)

// New 用已有 Redis 客户端构造后端。rdb 通常是 *redis.Client（Sentinel /
// Cluster 场景用 *redis.UniversalClient / *redis.ClusterClient，Watch 的
// Pub/Sub 订阅两者都支持）；连接生命周期归调用方，Close 不关闭 rdb。
func New(rdb redis.UniversalClient, opts ...Option) *Client {
	c := &Client{
		rdb:           rdb,
		logger:        slog.Default(),
		keyPrefix:     defaultKeyPrefix,
		ttl:           defaultTTL,
		watchFallback: defaultWatchFallbackInterval,
		watchers:      make(map[*watcher]struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// Register 注册或覆盖实例：实例键 SET EX ttl + 索引 SADD + 发布变更事件，
// 同一 pipeline 内按序执行。同一 ID 重复注册视为覆盖更新（last-write-wins
// upsert，Backend 幂等契约）。
func (c *Client) Register(ctx context.Context, inst registry.Instance) error {
	if err := c.checkOpen(); err != nil {
		return err
	}
	if err := inst.Validate(); err != nil {
		return err
	}
	data, err := json.Marshal(inst)
	if err != nil {
		return fmt.Errorf("registryredis: marshal instance %s/%s: %w", inst.Name, inst.ID, err)
	}
	pipe := c.rdb.Pipeline()
	pipe.Set(ctx, c.instanceKey(inst.Name, inst.ID), data, c.ttl)
	pipe.SAdd(ctx, c.indexKey(inst.Name), inst.ID)
	pipe.Publish(ctx, c.eventChannel(inst.Name), eventRegister+":"+inst.ID)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("registryredis: register %s/%s: %w", inst.Name, inst.ID, err)
	}
	return nil
}

// Heartbeat 经 Lua 脚本续命实例键 TTL；键已过期或不存在时返回
// registry.ErrNotRegistered（与 Consul TTL check 失败同语义）。
func (c *Client) Heartbeat(ctx context.Context, inst registry.Instance) error {
	if err := c.checkOpen(); err != nil {
		return err
	}
	if inst.Name == "" || inst.ID == "" {
		return registry.ErrBadName
	}
	n, err := c.rdb.Eval(ctx, expireScript,
		[]string{c.instanceKey(inst.Name, inst.ID)}, c.ttl.Milliseconds()).Int()
	if err != nil {
		return fmt.Errorf("registryredis: heartbeat %s/%s: %w", inst.Name, inst.ID, err)
	}
	if n == 0 {
		return registry.ErrNotRegistered
	}
	return nil
}

// Deregister 注销实例；DEL/SREM 对不存在的键与成员天然 no-op，注销不存在
// 的实例视为成功（Backend 幂等契约）。
func (c *Client) Deregister(ctx context.Context, inst registry.Instance) error {
	if err := c.checkOpen(); err != nil {
		return err
	}
	if inst.Name == "" || inst.ID == "" {
		return registry.ErrBadName
	}
	pipe := c.rdb.Pipeline()
	pipe.Del(ctx, c.instanceKey(inst.Name, inst.ID))
	pipe.SRem(ctx, c.indexKey(inst.Name), inst.ID)
	pipe.Publish(ctx, c.eventChannel(inst.Name), eventDeregister+":"+inst.ID)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("registryredis: deregister %s/%s: %w", inst.Name, inst.ID, err)
	}
	return nil
}

// List 返回服务当前的全量实例快照：SMEMBERS 读索引，pipeline GET 逐个取
// 实例键；已过期的成员由本次读惰性移出索引。
func (c *Client) List(ctx context.Context, service string) ([]registry.Instance, error) {
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	if service == "" {
		return nil, registry.ErrBadName
	}
	return c.query(ctx, service)
}

// Watch 返回 Pub/Sub 推送式 Watcher：事件消息或兜底 tick 触发重拉全量快照
// Push（缓冲 1 最新替换，快速变更合并），下一次 Next 交付最新快照；首次
// Next 立即返回当前快照（含空列表）。
func (c *Client) Watch(ctx context.Context, service string) (registry.Watcher, error) {
	if service == "" {
		return nil, registry.ErrBadName
	}
	// Watcher 生命周期归 Close（与内存后端一致），不随 Watch 调用方的 ctx
	// 取消而终止；WithoutCancel 仅保留 ctx 上的值（如追踪信息）。
	loopCtx := context.WithoutCancel(ctx)
	pubsub := c.rdb.Subscribe(loopCtx, c.eventChannel(service))
	var w *watcher
	w = &watcher{
		WatcherBase: registry.NewWatcherBase[registry.Instance](loopCtx, func() {
			c.mu.Lock()
			delete(c.watchers, w)
			c.mu.Unlock()
		}),
		c:       c,
		service: service,
		pubsub:  pubsub,
	}
	// closed 检查必须与注册同一临界区：否则落在 Close 窗口内的 Watcher
	// 无人停止（goroutine 与订阅泄漏）。
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = pubsub.Close()
		return nil, registry.ErrClosed
	}
	c.watchers[w] = struct{}{}
	c.mu.Unlock()
	go w.loop()
	return w, nil
}

// Close 停止全部 Watcher 并拒绝后续读写（registry.ErrClosed）；幂等。
// New 注入的 Redis 客户端不由本方法关闭——连接生命周期归调用方
// （「caller-built client 不负责关闭」契约）。
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	watchers := make([]*watcher, 0, len(c.watchers))
	for w := range c.watchers {
		watchers = append(watchers, w)
	}
	c.mu.Unlock()
	for _, w := range watchers {
		_ = w.Close()
	}
	return nil
}

// query 取一次全量快照（List 与 Watch 重拉的共享读路径）：SMEMBERS 读索引，
// pipeline GET 逐个取实例键；nil 成员已过期，惰性 SREM。
func (c *Client) query(ctx context.Context, name string) ([]registry.Instance, error) {
	ids, err := c.rdb.SMembers(ctx, c.indexKey(name)).Result()
	if err != nil {
		return nil, fmt.Errorf("registryredis: smembers %s: %w", name, err)
	}
	instances := make([]registry.Instance, 0, len(ids))
	if len(ids) == 0 {
		return instances, nil
	}
	pipe := c.rdb.Pipeline()
	gets := make([]*redis.StringCmd, len(ids))
	for i, id := range ids {
		gets[i] = pipe.Get(ctx, c.instanceKey(name, id))
	}
	// 实例键过期在 pipeline 里以 redis.Nil 冒出（v9 的 Exec 会把首个命令错误
	// 透传，包括 Nil），此处与逐命令分支都按「已过期」容忍。
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("registryredis: pipeline get %s: %w", name, err)
	}
	var expired []string
	for i, get := range gets {
		data, err := get.Bytes()
		if errors.Is(err, redis.Nil) {
			expired = append(expired, ids[i])
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("registryredis: get %s/%s: %w", name, ids[i], err)
		}
		var inst registry.Instance
		if err := json.Unmarshal(data, &inst); err != nil {
			// 解码失败必须 Warn 并移出索引：静默跳过会让实例无痕消失且每次
			// 读重复失败；移出后重注册即可恢复。
			c.logger.Warn("registryredis: instance decode failed, removing from index",
				"service", name, "id", ids[i], "err", err)
			expired = append(expired, ids[i])
			continue
		}
		instances = append(instances, inst)
	}
	if len(expired) > 0 {
		// 尽力而为的惰性清理：失败只意味着下次读再清一次，不影响本次结果。
		if err := c.rdb.SRem(ctx, c.indexKey(name), toAny(expired)).Err(); err != nil {
			c.logger.Warn("registryredis: lazy index cleanup failed", "service", name, "err", err)
		}
	}
	return instances, nil
}

func (c *Client) checkOpen() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return registry.ErrClosed
	}
	return nil
}

func (c *Client) instanceKey(service, id string) string {
	return c.keyPrefix + "instance/" + service + "/" + id
}

func (c *Client) indexKey(service string) string {
	return c.keyPrefix + "service/" + service
}

func (c *Client) eventChannel(service string) string {
	return c.keyPrefix + "events/" + service
}

// toAny 展开 []string 为 []any（SRem 变参用），避免依赖驱动对切片成员的
// 隐式展平行为。
func toAny(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

// watcher 是 Pub/Sub 推送式 Watcher：复用 registry.WatcherBase 推送骨架
// （缓冲 1 最新替换的合并语义、Close 幂等且权威于挂起推送、首次 Next 注入
// 查询闭包）。后台循环订阅服务频道，事件消息或兜底 tick 到达即重拉全量
// 快照 Push。
type watcher struct {
	*registry.WatcherBase[registry.Instance]

	c       *Client
	service string
	pubsub  *redis.PubSub
}

// Next 首次调用立即查询并返回当前快照（含空列表）；之后阻塞至集合变化、
// ctx 取消或 Close（返回 registry.ErrClosed）。首次查询前先排空积压推送：
// 查询结果的状态总不早于积压内容，排空后不会把陈旧快照交给已见过更新的
// 调用方。
func (w *watcher) Next(ctx context.Context) ([]registry.Instance, error) {
	return w.WatcherBase.Next(ctx, func() ([]registry.Instance, error) {
		w.Drain()
		return w.c.query(ctx, w.service)
	})
}

// loop 是 Watcher 的后台循环（Watch 启动）：事件消息或兜底 tick 到达即重拉
// 快照 Push（缓冲 1 最新替换，快速变更合并）；Done（Close）退出并关闭订阅。
// 订阅断线（消息通道关闭）不退出——退化为 tick 驱动并在下个 tick 重建订阅，
// Pub/Sub 丢消息由兜底重拉兜住。
func (w *watcher) loop() {
	pubsub := w.pubsub
	msgCh := pubsub.Channel()
	ticker := time.NewTicker(w.c.watchFallback)
	defer ticker.Stop()
	defer func() { _ = pubsub.Close() }()
	for {
		select {
		case <-w.Done():
			return
		case _, ok := <-msgCh:
			if !ok {
				msgCh = nil // 关闭的通道在 select 里恒就绪，必须摘除防忙转
				continue
			}
			w.refresh()
		case <-ticker.C:
			if msgCh == nil {
				old := pubsub
				pubsub = w.c.rdb.Subscribe(w.Ctx(), w.c.eventChannel(w.service))
				msgCh = pubsub.Channel()
				_ = old.Close()
			}
			w.refresh()
		}
	}
}

// refresh 重拉一次全量快照并 Push（查询预算 watchQueryTimeout）；失败只
// Warn 不退出——瞬时网络抖动，等下一次消息/tick 重试。
func (w *watcher) refresh() {
	if w.stopped() {
		return
	}
	ctx, cancel := context.WithTimeout(w.Ctx(), watchQueryTimeout)
	defer cancel()
	instances, err := w.c.query(ctx, w.service)
	if err != nil {
		w.c.logger.Warn("registryredis: watch refresh failed", "service", w.service, "err", err)
		return
	}
	w.Push(instances)
}

func (w *watcher) stopped() bool {
	select {
	case <-w.Done():
		return true
	default:
		return false
	}
}
