// Package outbox 是事务性 outbox 的投递用例：把 outbox 里尚未发布的事件异步发到消息系统。
//
// 它属于应用层：只认识两个出站端口——Store（取事件并原子标记）与 Publisher（发事件）——
// 实现分别在 infrastructure/postgres 与 infrastructure/kafka。除标准库外它不依赖任何东西：
// 不依赖 PostgreSQL、Kafka，也不依赖 Wire 或 igniti——Relay 只是带 Run 方法的普通对象，
// 由组合根用 igniti.UnitFunc 交给 igniti.Run。
package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Event 是 outbox 里的一条待发布事件。Topic 是逻辑 topic 名，由 Publisher 解析成物理 topic。
type Event struct {
	Topic   string
	Key     string
	Payload []byte
}

// Store 是 outbox 的出站端口。
type Store interface {
	// Dispatch 取最多 limit 条未发布事件，对每条调用 publish；全部成功后把这批原子标记为已发布，
	// 返回处理条数。任一 publish 失败：整批回滚并返回错误，事件留待下个 tick 重投（at-least-once）。
	// 多实例并发调用不得取到同一行。
	Dispatch(ctx context.Context, publish func(context.Context, Event) error, limit int) (int, error)
}

// Publisher 是事件出口端口。
type Publisher interface {
	Publish(ctx context.Context, ev Event) error
}

// Clock 是 relay 用例的时间端口：只用到“在 d 之后唤醒”这一件事。
// 端口由应用层自己定义——组合根注入 clock.Real()，测试注入 clock.Fake，两者都满足它。
type Clock interface {
	After(d time.Duration) <-chan time.Time
}

// Config 配置 relay 的轮询。零值字段取文档标注的默认值，负数在构造期报错。
type Config struct {
	// Interval 是两次轮询之间的间隔；0 表示 DefaultInterval。
	Interval time.Duration `yaml:"interval"`
	// Batch 是单次轮询最多投递的事件数；0 表示 DefaultBatch。
	Batch int `yaml:"batch"`
}

// Config 零值字段的默认值。
const (
	DefaultInterval = 200 * time.Millisecond
	DefaultBatch    = 100
)

// Relay 按固定间隔轮询 outbox 并发布事件。
type Relay struct {
	store   Store
	publish Publisher
	cfg     Config
	clk     Clock
	logger  *slog.Logger
}

// NewRelay 创建 relay。c 是时间端口；logger 未注入时读 slog.Default()。
func NewRelay(store Store, publish Publisher, cfg Config, c Clock, logger *slog.Logger) (*Relay, error) {
	if cfg.Interval < 0 {
		return nil, fmt.Errorf("outbox: interval must not be negative, got %s", cfg.Interval)
	}
	if cfg.Batch < 0 {
		return nil, fmt.Errorf("outbox: batch must not be negative, got %d", cfg.Batch)
	}
	if cfg.Interval == 0 {
		cfg.Interval = DefaultInterval
	}
	if cfg.Batch == 0 {
		cfg.Batch = DefaultBatch
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{store: store, publish: publish, cfg: cfg, clk: c, logger: logger}, nil
}

// Run 轮询直到 ctx 取消。启动时先投递一次（上个进程留在 outbox 里的事件不必等第一个 tick），
// 之后每个 tick 投递一批。单次投递失败只记日志：事件还在 outbox 里，下个 tick 会重试。
func (r *Relay) Run(ctx context.Context) error {
	r.tick(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-r.clk.After(r.cfg.Interval):
			r.tick(ctx)
		}
	}
}

func (r *Relay) tick(ctx context.Context) {
	n, err := r.store.Dispatch(ctx, r.publish.Publish, r.cfg.Batch)
	switch {
	case err != nil && !errors.Is(err, context.Canceled):
		r.logger.WarnContext(ctx, "outbox: relay failed", "error", err)
	case n > 0:
		r.logger.InfoContext(ctx, "outbox: relayed events", "count", n)
	}
}
