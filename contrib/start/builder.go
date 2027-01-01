package start

import (
	"context"
	"log/slog"

	"github.com/deeplooplabs/orbit"
)

// Builder 是 starter 在 Build 里登记组件、取共用对象的入口，由 *Bootstrap 实现。
//
// 登记顺序就是收尾顺序的来源：所有收尾都按登记逆序执行（先建好的资源后关）。
// 只在装配态有效——Bootstrap 封口（启用失败、Abort、Run 已开始）之后，每个登记方法都返回
// 包裹 ErrSealed 的错误；五个取值方法（Config / Logger / LevelVar / Health / Emitter）任何时刻都能调。
type Builder interface {
	// Config 是 New 从应用配置里取到的 start.Config 段。
	Config() Config
	// Logger 是装配层的日志器，按 Config.Logging 建好。
	Logger() *slog.Logger
	// LevelVar 是 Logger 级别的动态来源：Config.Logging.Level 启动时写进它，运行期可以再改。
	// /loglevel 这类端点接到它上面，改的就是应用自己的日志级别。
	LevelVar() *slog.LevelVar
	// Health 是健康注册表，已交给 Run 推进状态。
	Health() *orbit.Health
	// Emitter 是本次运行的事件作用域。
	Emitter() *orbit.Emitter

	// Unit 登记一个运行单元，交给 Run 并发启动。名字用于日志与事件归属，必须非空且不重复。
	Unit(name string, u orbit.Unit) error
	// Closer 登记必须在全部 unit 停止之后关闭的被动资源：与 orbit.WithClosers 同一个阶段（内核的关资源阶段）、
	// 共享 close_timeout 预算、按登记逆序。预算耗尽时内核会跳过没轮到的 closer，Run 返回前 Bootstrap 再用
	// 一份新的预算把它们补关——登记的 closer 最终恰好被关一次。nil 被跳过。
	Closer(cs ...orbit.Closer) error
	// Cleanup 登记函数形态的收尾，Google Wire 注入器返回的 cleanup 就是这个形状。它与 Closer 登记的资源
	// 进同一张表、按登记逆序，所以写在 starter 启用之后就会抢在 starter 的资源之前执行（业务组件先于
	// 它们用到的连接池收尾）。不带 ctx、不返回 error；需要这两样时用 Closer(orbit.CloseFunc(fn))。
	// nil 被跳过。手工装配里用 Attach 代劳。
	Cleanup(fns ...func()) error
	// Drain 登记摘流动作（注销注册中心等），语义同 orbit.WithDrain。nil 被跳过。
	Drain(fns ...func(context.Context) error) error
	// Check 登记一个健康检查，语义同 orbit.Health.Register（空名、nil、重名返回错误）。
	Check(name string, fn func(context.Context) error) error
}

var _ Builder = (*Bootstrap)(nil)

// Logger 是 Wire 的投影 provider：从 Bootstrap 取日志器，供只要 *slog.Logger 的业务构造函数使用。
func Logger(b *Bootstrap) *slog.Logger { return b.Logger() }

// Health 是 Wire 的投影 provider：从 Bootstrap 取健康注册表。
func Health(b *Bootstrap) *orbit.Health { return b.Health() }

// Emitter 是 Wire 的投影 provider：从 Bootstrap 取事件作用域。
func Emitter(b *Bootstrap) *orbit.Emitter { return b.Emitter() }
