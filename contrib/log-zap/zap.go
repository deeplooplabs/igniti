// Package zap 把 zap 接进 igniti 的日志接线：JSON / Console 的签名匹配
// ignitilog.NewHandler 的 build 参数，与 StdlibJSON / StdlibText 可互换。
//
//	h, flush, err := ignitilog.NewHandler(zap.JSON, ignitilog.Config{
//		Level:  "info",
//		Writer: os.Stderr,
//	})
//	logger := slog.New(ignitilog.NewAttrsHandler(h))
//	// 关停时刷出（或交给框架：igniti.WithClosers(ignitilog.Closer{F: flush})）
//
// 包名就是 zap，与 go.uber.org/zap 同名：同一文件同时 import 两者时，请给本包起别名
// （如 ignitizap "github.com/deeplooplabs/igniti/contrib/log-zap"），包内用 gozap 引用上游。
//
// 做什么：
//   - 记录经 go.uber.org/zap/exp/zapslog（zap 官方的 slog.Handler）写进 zapcore.Core。
//     字段键跟 zap 预设（JSON：level / ts / msg / caller；Console：L / T / M / C），
//     值的编码跟 slog（时间 RFC3339Nano、duration 纳秒整数）——换后端不改变量的单位。
//   - 级别由 Config.LevelVar 驱动：contrib/builtin/debug 的 /loglevel 运行时改级别即时生效；
//     低于当前级别的记录不记（与标准库 handler 同语义）。zap 没有 trace：门槛放到 Debug 以下时，
//     更低的自定义级别（如 LevelDebug-4）以 debug 写出。
//   - Flushable 由 ignitilog.NewHandler 按 Writer 能力派生（bufio Flush / 普通文件 fsync），
//     本包不另造一份。
//
// 不做什么：
//   - 不隐式附带堆栈：zapslog 默认给 Error 及以上记录加 stacktrace，本包关掉，与
//     StdlibJSON / StdlibText 对齐（slog 没有堆栈语义；contrib 包的 5xx 与生命周期错误日志
//     带上调用点堆栈只会是噪音）。需要堆栈、采样、hooks 或多路输出时，自建 zapcore.Core
//     并直接用 zapslog.NewHandler。
//   - 不调 slog.SetDefault，不读环境变量 / os.Args / 配置文件，不 import 核心 igniti。
package zap

import (
	"context"
	"log/slog"
	"math"

	gozap "go.uber.org/zap"
	"go.uber.org/zap/exp/zapslog"
	"go.uber.org/zap/zapcore"

	ignitilog "github.com/deeplooplabs/igniti/contrib/builtin/log"
)

// noStacktrace 是任何 slog.Level 都达不到的门槛，用来关掉 zapslog 默认的 Error 及以上堆栈。
const noStacktrace = slog.Level(math.MaxInt)

// JSON 按 Config 构造 zap JSON 编码的 slog.Handler，签名匹配 ignitilog.NewHandler 的
// build 参数，可直接传入 NewHandler，也可独立调用（归一化规则同 StdlibJSON，Level 非法时返回 error）。
//
// 字段键跟 zap.NewProductionEncoderConfig：level（小写）、ts、msg、caller（仅 AddSource）。
// 与该预设的两处不同：ts 是 RFC3339Nano 字符串而非 epoch 浮点，duration 是纳秒整数而非
// 秒浮点——与 StdlibJSON 的值编码一致。
func JSON(cfg ignitilog.Config) (slog.Handler, error) {
	enc := gozap.NewProductionEncoderConfig()
	enc.EncodeTime = zapcore.RFC3339NanoTimeEncoder
	enc.EncodeDuration = zapcore.NanosDurationEncoder
	return via(zapcore.NewJSONEncoder(enc), cfg)
}

// Console 按 Config 构造 zap console 编码的 slog.Handler（人类可读、无颜色：时间 / 大写级别 /
// 消息以制表符分隔，字段以 JSON 对象附在行尾），签名匹配 ignitilog.NewHandler 的 build 参数，
// 可直接传入 NewHandler，也可独立调用。
//
// 字段键跟 zap.NewDevelopmentEncoderConfig：L（大写级别）、T、M、C（仅 AddSource）；
// 时间同样是 RFC3339Nano，duration 按 zap 预设写成正文字符串（如 1.5s，与 StdlibText 一致）。
func Console(cfg ignitilog.Config) (slog.Handler, error) {
	enc := gozap.NewDevelopmentEncoderConfig()
	enc.EncodeTime = zapcore.RFC3339NanoTimeEncoder
	return via(zapcore.NewConsoleEncoder(enc), cfg)
}

// via 复用 ignitilog.NewHandler 的 Config 归一化（Level 解析、Writer 默认、LevelVar），
// 让 JSON / Console 直接调用与经 NewHandler 调用行为一致。由此派生的 Flushable 按 Writer
// 能力适配，调用方经 NewHandler 时拿到的就是它，这里用不上。
func via(enc zapcore.Encoder, cfg ignitilog.Config) (slog.Handler, error) {
	h, _, err := ignitilog.NewHandler(newBuild(enc), cfg)
	return h, err
}

// newBuild 返回把已归一化的 Config 接到 enc 的 build 函数（Writer、LevelVar 均非 nil）。
func newBuild(enc zapcore.Encoder) func(ignitilog.Config) (slog.Handler, error) {
	return func(cfg ignitilog.Config) (slog.Handler, error) {
		// Lock：Config.Writer 只承诺是 io.Writer，不承诺并发安全（标准库 handler 自带锁，
		// zapcore 不带）。AddSync 保留 Writer 自身的 Sync（如 *os.File）。
		ws := zapcore.Lock(zapcore.AddSync(cfg.Writer))
		// core 自身全开：级别由外面的 gate 按 LevelVar 把关。
		core := zapcore.NewCore(enc, ws, zapcore.DebugLevel)
		return gate{
			lv: cfg.LevelVar,
			inner: zapslog.NewHandler(core,
				zapslog.WithCaller(cfg.AddSource),
				zapslog.AddStacktraceAt(noStacktrace),
			),
		}, nil
	}
}

// gate 是包在 zapslog.Handler 外面的级别门：直接读 LevelVar，低于当前级别的记录一律不记
// （与标准库 handler 同语义）。不能只靠 zapcore 的级别门：zapslog 先把 slog 级别折成 zap 的
// Debug / Info / Warn / Error 四级再问 core，低于 Debug 的自定义级别（如拿 LevelDebug-4 当
// trace 用）会被当成 Debug 放行；所以 core 全开、由这里把关——门槛降到这些级别以下时，
// 它们以 debug 级别写出（zap 没有 trace）。
type gate struct {
	inner slog.Handler
	lv    *slog.LevelVar
}

func (g gate) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= g.lv.Level() && g.inner.Enabled(ctx, level)
}

func (g gate) Handle(ctx context.Context, r slog.Record) error { return g.inner.Handle(ctx, r) }

func (g gate) WithAttrs(attrs []slog.Attr) slog.Handler {
	return gate{inner: g.inner.WithAttrs(attrs), lv: g.lv}
}

func (g gate) WithGroup(name string) slog.Handler {
	return gate{inner: g.inner.WithGroup(name), lv: g.lv}
}
