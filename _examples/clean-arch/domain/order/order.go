// Package order 是订单上下文的领域层：聚合、领域事件与仓储端口。
//
// 领域层是最内层，除标准库外不依赖任何东西——业务规则与不变量只在这里表达。
// 用例在应用层（application/orderapp），仓储端口由基础设施层实现
// （infrastructure/postgres 与测试用的 infrastructure/ordermem）。依赖方向只能从外向内。
package order

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"
)

// Status 是订单状态。
type Status string

const (
	// StatusCreated：订单已创建，等待异步确认。
	StatusCreated Status = "created"
	// StatusConfirmed：订单已确认。
	StatusConfirmed Status = "confirmed"
)

// 领域错误。调用方用 errors.Is 判断，不要匹配错误文本。
var (
	// ErrInvalidAmount 表示下单金额不是正数。
	ErrInvalidAmount = errors.New("order: amount must be positive")
	// ErrNotFound 表示订单不存在。
	ErrNotFound = errors.New("order: not found")
)

// Order 是订单聚合根。状态只能经 New 与 Confirm 改变，不变量因此绕不过去：
// 金额恒为正，状态只会从 created 走到 confirmed。
//
// 新订单用 New 创建，从存储重建用 Reconstitute。
type Order struct {
	id        string
	amount    int64
	status    Status
	createdAt time.Time // 由存储在落库时赋值；新订单上是零值

	events []Event // 已记录、尚未持久化的领域事件
}

// ID 返回订单 ID。
func (o *Order) ID() string { return o.id }

// Amount 返回订单金额。
func (o *Order) Amount() int64 { return o.amount }

// Status 返回订单状态。
func (o *Order) Status() Status { return o.status }

// CreatedAt 返回订单的创建时间；尚未落库的订单返回零值。
func (o *Order) CreatedAt() time.Time { return o.createdAt }

// New 创建一张新订单：amount 必须为正。订单 ID 在领域内生成；创建即记录 Created 事件，
// 仓储把它与订单在同一事务里落库（事务性 outbox）。
func New(amount int64) (*Order, error) {
	if amount <= 0 {
		return nil, fmt.Errorf("order: new: %w (got %d)", ErrInvalidAmount, amount)
	}
	o := &Order{id: rand.Text(), amount: amount, status: StatusCreated}
	o.record(Created{OrderID: o.id, Amount: amount})
	return o, nil
}

// Reconstitute 用存储中的数据重建订单；它不带未持久化的事件。
func Reconstitute(id string, amount int64, status Status, createdAt time.Time) *Order {
	return &Order{id: id, amount: amount, status: status, createdAt: createdAt}
}

// Confirm 把订单推进到 StatusConfirmed。已确认的订单原样返回：消息是 at-least-once 投递，
// 同一事件可能到达多次，重复确认必须无害。
//
// 确认不记录领域事件：这个示例里没有下游关心它。真实项目里如果有，就在这里 record，
// outbox 与 relay 不需要改——它们只认识“事件名即逻辑 topic 名”这一条约定。
func (o *Order) Confirm() {
	if o.status == StatusCreated {
		o.status = StatusConfirmed
	}
}

// Events 返回尚未持久化的领域事件（只读视图）。
func (o *Order) Events() []Event { return o.events }

// PullEvents 返回尚未持久化的领域事件并清空。仓储在持久化聚合时调用它：
// 事件与聚合状态必须落进同一个事务，否则事务性 outbox 的原子性就没了。
func (o *Order) PullEvents() []Event {
	events := o.events
	o.events = nil
	return events
}

func (o *Order) record(ev Event) { o.events = append(o.events, ev) }

// Event 是领域事件：聚合状态变化的事实。
//
// 事件名就是它的逻辑 topic 名——outbox 行、消息系统的注册表与订阅引用的都是事件名，
// 物理 topic 名只出现在配置里。
type Event interface {
	EventName() string
}

// CreatedEventName 是“订单已创建”事件的名字。
const CreatedEventName = "order.created"

// Created 表示订单已创建。json tag 是这个事件对外发布的契约，生产与消费两侧共用。
type Created struct {
	OrderID string `json:"order_id"`
	Amount  int64  `json:"amount"`
}

// EventName 返回事件名。
func (Created) EventName() string { return CreatedEventName }

// Repository 是订单聚合的仓储端口，由基础设施层实现。
//
// Add 与 Save 都在同一个事务里写入聚合状态和它尚未持久化的领域事件，并返回落库后的聚合
// （含存储赋的 CreatedAt）。调用方之后只用返回值：传入的聚合已被取走事件，不再代表存储中的状态。
// 调用失败时也是如此——事件已经从聚合上取走，而事务回滚了它们并没有落库。重试前要从存储重新读出聚合
// （像 ConfirmOrder 那样），不要拿同一个对象再存一次。
type Repository interface {
	// Add 持久化一张新订单。
	Add(ctx context.Context, o *Order) (*Order, error)
	// Find 按 ID 读取订单；不存在时返回包装了 ErrNotFound 的错误。
	Find(ctx context.Context, id string) (*Order, error)
	// Save 持久化订单的状态变更；订单已不存在时返回包装了 ErrNotFound 的错误。
	Save(ctx context.Context, o *Order) (*Order, error)
}
