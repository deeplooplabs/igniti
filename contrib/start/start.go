// Package start 提供 orbit 的装配层：应用加载好配置、声明要用哪些 starter，剩下的都由它来做——
// 按配置建日志、健康注册表与事件作用域，给每个 starter 找到它的配置段并构造它，收尾时按逆序关掉
// 建好的一切。组织方式与 Spring Boot starter 同构，启用是显式声明的：没有 import 即生效。
//
// 这一层以求开发者体验为先；orbit 内核仍然尽可能显式，两者互不影响。
//
// 配置：结构体就是配置文件的形状。应用把 start.Config 内嵌进自己的 orbit 段，用到的每个 starter 的
// Config 各占一个字段，仍由 contrib/config 加载（严格解码、环境变量覆盖都不变）：
//
//	type Orbit struct {
//	    start.Config         `yaml:",inline"` // logging / health / 四个关停预算
//	    Server  ServerConfig `yaml:"server"`  // 里面有 HTTP webstarter.Config
//	    Data    DataConfig   `yaml:"data"`    // 里面有 Databases sqlstarter.Config
//	}
//
// 装配：把整份配置交给 New，用 With 声明 starter。装配层按类型在配置里找到每个 starter 的 Config 段
// （必须恰好一处），替应用构造它；业务代码要它的产物时用 Get 取：
//
//	boot, abort, err := start.New(ctx, cfg, start.With(sqlstarter.Starter, webstarter.Starter))
//	if err != nil {
//	    return err // 任一 starter 起不来：已建好的资源在 New 里就逆序回滚完了
//	}
//	defer abort() // 没走到 Run（或 Run 之前失败）时逆序回滚已建好的资源；Run 之后只负责最后一次日志刷出
//	store, closeStore, err := kv.New(sqlstarter.Starter.Get(boot), boot.Logger())
//	if err := boot.Attach(closeStore, err); err != nil {
//	    return err
//	}
//	api.Mount(webstarter.Starter.Get(boot).Mux(), cfg.API, store, boot.Logger())
//	return boot.Run()
//
// 定制一个 starter（钩子、根 handler）用它自己的 With，传进去的是该 starter 包的 Option：
//
//	start.With(sqlstarter.Starter.With(sqlstarter.WithLogging()), webstarter.Starter)
//
// 用 Google Wire 时 Bootstrap 也在依赖图里：wire.Build 列上 start.New、一个 []start.Option 的
// provider（New 是可变参数），业务 provider 用 start.Logger / start.Health / start.Emitter 取投影；
// 需要业务产物的 starter 用它自己的 Provide 启用（内部同样是 Enable），其余的仍声明在 start.With 里。
// 注入器返回的 cleanup 用 Cleanup 登记进 Bootstrap：
//
//	d, cleanup, err := initialize(ctx, cfg)
//	if err != nil {
//		return err // 生成物已按构造的逆序回滚；start.New 的 cleanup 在链的最末，Bootstrap 也一并回滚
//	}
//	if err := d.Boot.Cleanup(cleanup); err != nil {
//		cleanup()
//		return err
//	}
//	return d.Boot.Run()
//
// 登记之后 cleanup 归 Bootstrap 管，不要再 defer 它（会执行两遍）：它登记在全部 starter 资源之后，
// 按逆序先执行——业务组件的收尾抢在 starter 登记的资源（连接池、监听器）之前，与构造顺序严格相反。
// 完整的可运行形态见 _examples/start。
//
// 写一个 starter（官方与第三方同一个入口，装配层不需要为它改一行）：包里声明一个 Starter 变量，
// 产物带一个 Build 方法——new 只存配置，校验、建资源、向 Builder 登记都在 Build 里：
//
//	var Starter = start.NewStarter("redis", newClient, (*Client).Build)
//
// 边界：
//   - 内核零改动：Run 只是把登记的 unit、closer、drain 与选项收齐后调用 orbit.Run。
//   - 没有 import 即生效、init 自注册、接口断言自动报名：starter 必须显式声明（start.With 或 Provide），
//     业务组件必须显式登记（见 DESIGN §1 第 1 条）。Get 只取得到 starter 的产物；业务组件之间的依赖
//     用普通构造函数参数传递。
//   - 不读环境变量、不读 os.Args、不读配置文件、不调 slog.SetDefault：配置由应用加载后
//     作为值传入。
//   - Bootstrap 是一次性的：一个进程生命周期对应一个实例，Run 只能调用一次。
package start

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/deeplooplabs/orbit"
	orbitlog "github.com/deeplooplabs/orbit/contrib/builtin/log"
)

// 内置的日志格式名（logging.format 的取值）。
const (
	// FormatText 是默认格式：标准库 slog 文本 handler（orbitlog.StdlibText）。
	FormatText = "text"
	// FormatJSON 是标准库 slog JSON handler（orbitlog.StdlibJSON）。
	FormatJSON = "json"
)

// defaultCloseTimeout 与 orbit.WithCloseTimeout 的默认值一致：close_timeout 未设置时，
// Run 返回后的收尾与回滚也用这个预算。
const defaultCloseTimeout = 5 * time.Second

// Config 是 orbit 配置段里归装配层的部分：日志、健康探针与四个关停预算。
//
// 应用把它内嵌进自己的配置结构体（yaml:",inline"），各 starter 的段并列声明：
//
//	type Orbit struct {
//	    start.Config         `yaml:",inline"`
//	    Server  ServerConfig `yaml:"server"`
//	    Data    DataConfig   `yaml:"data"`
//	}
//
// 对应的 YAML：
//
//	orbit:
//	  logging: {level: debug, format: json}
//	  health: {check_timeout: 2s}
//	  drain_timeout: 5s
//	  drain_func_timeout: 3s
//	  shutdown_timeout: 10s
//	  close_timeout: 5s
//	  server: {...}
//	  data: {...}
//
// New 在应用传来的整份配置里按类型找到它，规则与 starter 的配置段相同：有且仅有一个 start.Config
// 类型的字段（值或非 nil 指针），找不到就报错。
//
// 时长字段零值 = 用内核默认值（结构体字段区分不了"没写"与"写了 0"，见 DESIGN §15.2）；
// 要显式的零预算，用 Run 的 orbit 选项覆盖。负数让 New 返回错误。
type Config struct {
	// Logging 是日志配置。
	Logging LoggingConfig `yaml:"logging" json:"logging"`
	// Health 是健康探针配置。
	Health HealthConfig `yaml:"health" json:"health"`

	// DrainTimeout 是摘流时等负载均衡传播的窗口，默认 0（不等）；只在优雅关停时等待。
	DrainTimeout time.Duration `yaml:"drain_timeout" json:"drain_timeout"`
	// DrainFuncTimeout 是 drain 动作（Bootstrap.Drain 登记的函数）的执行预算，默认 3s。
	DrainFuncTimeout time.Duration `yaml:"drain_func_timeout" json:"drain_func_timeout"`
	// ShutdownTimeout 是停止阶段（取消 unit、并发 Down、等 Up 返回）的预算，默认 10s。
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout" json:"shutdown_timeout"`
	// CloseTimeout 是关资源阶段的预算，默认 5s。Run 返回之后的收尾与装配失败后的回滚也用它。
	CloseTimeout time.Duration `yaml:"close_timeout" json:"close_timeout"`
}

// LoggingConfig 是日志配置（orbit.logging）。
type LoggingConfig struct {
	// Level 是级别名：debug / info / warn / error，默认 info。
	Level string `yaml:"level" json:"level"`
	// Format 是日志格式名：text（默认）/ json，或 WithLogFormat 注册的名字。
	Format string `yaml:"format" json:"format"`
	// AddSource 在日志里附带源码位置。
	AddSource bool `yaml:"add_source" json:"add_source"`
}

// HealthConfig 是健康探针配置（orbit.health）。
type HealthConfig struct {
	// CheckTimeout 是 readiness 端点里单项检查的预算，默认 2s（orbithealth.DefaultCheckTimeout）。
	// 由挂载探针的 starter（如 contrib/web/starter）读取。
	CheckTimeout time.Duration `yaml:"check_timeout" json:"check_timeout"`
}

func (c Config) validate() error {
	if d := c.DrainTimeout; d < 0 {
		return fmt.Errorf("start: drain_timeout must not be negative, got %s", d)
	}
	if d := c.DrainFuncTimeout; d < 0 {
		return fmt.Errorf("start: drain_func_timeout must not be negative, got %s", d)
	}
	if d := c.ShutdownTimeout; d < 0 {
		return fmt.Errorf("start: shutdown_timeout must not be negative, got %s", d)
	}
	if d := c.CloseTimeout; d < 0 {
		return fmt.Errorf("start: close_timeout must not be negative, got %s", d)
	}
	if d := c.Health.CheckTimeout; d < 0 {
		return fmt.Errorf("start: health.check_timeout must not be negative, got %s", d)
	}
	return nil
}

// logBuild 是日志格式的构造函数，与 orbitlog.NewHandler 的 build 参数同一个签名。
type logBuild = func(orbitlog.Config) (slog.Handler, error)

type settings struct {
	writer   io.Writer
	levelVar *slog.LevelVar
	formats  map[string]logBuild
	starters []Declaration
}

// Option 配置 New。选项在 New 里生效，非法取值让 New 返回错误。
type Option func(*settings) error

// With 声明要启用的 starter，New 按书写顺序启用它们；写多次 With 时先后拼接。
// starter 需要定制时用它的 With 方法带上选项：
//
//	start.With(sqlstarter.Starter.With(sqlstarter.WithLogging()), webstarter.Starter)
//
// 每个 starter 在配置里按类型找自己的配置段（必须恰好一处）并由装配层构造，应用不写一行构造代码。
// 任何一个起不来，New 就返回错误，已建好的资源在 New 里回滚完。
func With(starters ...Declaration) Option {
	return func(s *settings) error {
		for _, st := range starters {
			if isNilValue(st) {
				return errors.New("start: With: starter is nil")
			}
			s.starters = append(s.starters, st)
		}
		return nil
	}
}

// WithWriter 设置日志输出目标，默认 os.Stderr。
func WithWriter(w io.Writer) Option {
	return func(s *settings) error {
		if w == nil {
			return errors.New("start: WithWriter: writer is nil")
		}
		s.writer = w
		return nil
	}
}

// WithLevelVar 指定日志级别的动态来源：logging.level 非空时写入它，之后仍可在运行期修改。
// 未指定时 New 自建一个，starter 在 Build 里用 Builder.LevelVar 取到的就是它（应用日志与
// /loglevel 这类端点因此天然共用同一个，不必再显式共享）；只有 New 之前就要拿到它的场合才需要本选项。
func WithLevelVar(lv *slog.LevelVar) Option {
	return func(s *settings) error {
		if lv == nil {
			return errors.New("start: WithLevelVar: level var is nil")
		}
		s.levelVar = lv
		return nil
	}
}

// WithLogFormat 注册一个日志格式，供 logging.format 按名字选用。build 的签名与
// orbitlog.NewHandler 的 build 参数一致，第三方日志后端直接传入：
//
//	start.WithLogFormat("zap", orbitzap.JSON)
//
// 内置的 text / json 可以被同名覆盖（例如让 logging.format: json 实际走 zerolog）。
func WithLogFormat(name string, build logBuild) Option {
	return func(s *settings) error {
		if name == "" {
			return errors.New("start: WithLogFormat: name is empty")
		}
		if build == nil {
			return fmt.Errorf("start: WithLogFormat: build is nil for format %q", name)
		}
		s.formats[name] = build
		return nil
	}
}

// New 按 cfg 建好日志、健康注册表与事件作用域，启用 start.With 声明的 starter，返回一个处于装配态的
// Bootstrap。
//
// cfg 是应用的整份配置（结构体，或指向结构体的指针）。New 在里面按类型找到 start.Config 段与各
// starter 的 Config 段：每个段必须有且仅有一个对应类型的字段，找不到、找到多处都在构造任何东西之前
// 报错。
//
// 第三个返回值是 Wire 约定的 cleanup，手工装配直接 defer 它：
//
//	boot, abort, err := start.New(ctx, cfg, start.With(...))
//	if err != nil {
//		return err
//	}
//	defer abort()
//
// 它的行为看 Bootstrap 停在哪一步：还没 Run 就逆序回滚已建好的资源，相当于 Abort；Run 已经返回则只把
// 日志再刷一次（Run 返回之后写的退出日志也要落盘）；Run 正在进行时是 no-op。
//
// 声明的 starter 里有起不来的（端口被占、数据库连不上），New 不返回 Bootstrap：已建好的资源在这里就
// 逆序回滚完，返回的错误形如 start: <名字>: <原因>，回滚本身出的错也合并在里面。
//
// ctx 贯穿整个生命周期：starter 的 Build 收到它，Run 也用它（调用方取消 = 优雅关停），
// 收尾的预算从它派生（继承取消）。ctx 为 nil 或调用时已取消，直接返回错误，不建任何东西。
func New(ctx context.Context, cfg any, opts ...Option) (*Bootstrap, func(), error) {
	if ctx == nil {
		return nil, nil, errors.New("start: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("start: %w", err)
	}

	// start.Config 段与 starter 的配置段同一条规则：按类型找，必须恰好一处。
	section, found, err := findSection(reflect.ValueOf(cfg), reflect.TypeFor[Config]())
	if err != nil {
		return nil, nil, fmt.Errorf("start: config: %w", err)
	}
	if !found {
		return nil, nil, errors.New("start: config has no start.Config section: embed it in your orbit section" +
			" (start.Config " + "`yaml:\",inline\"`" + ")")
	}
	config := section.Interface().(Config)
	if err := config.validate(); err != nil {
		return nil, nil, err
	}

	s := &settings{formats: map[string]logBuild{
		FormatText: orbitlog.StdlibText,
		FormatJSON: orbitlog.StdlibJSON,
	}}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(s); err != nil {
			return nil, nil, err
		}
	}

	format := config.Logging.Format
	if format == "" {
		format = FormatText
	}
	build, ok := s.formats[format]
	if !ok {
		return nil, nil, fmt.Errorf("start: logging: unknown format %q (available: %s)", format, knownFormats(s.formats))
	}
	if s.levelVar == nil {
		s.levelVar = new(slog.LevelVar)
	}
	h, flush, err := orbitlog.NewHandler(build, orbitlog.Config{
		Level:     config.Logging.Level,
		LevelVar:  s.levelVar,
		Writer:    s.writer,
		AddSource: config.Logging.AddSource,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("start: logging: %w", err)
	}

	b := &Bootstrap{
		ctx:       ctx,
		cfg:       config,
		cfgRoot:   reflect.ValueOf(cfg),
		levelVar:  s.levelVar,
		logger:    slog.New(orbitlog.NewAttrsHandler(h)),
		flush:     flush,
		health:    orbit.NewHealth(),
		emitter:   orbit.NewEmitter(),
		unitNames: map[string]struct{}{},
		products:  map[string]any{},
	}
	if err := b.enableDeclared(s.starters); err != nil {
		// 资源一建好就登记在收尾表里，这里整表逆序回滚；回滚出的错与原因一起返回。
		if rb := b.abort(nil); rb != nil {
			return nil, nil, errors.Join(err, rb)
		}
		return nil, nil, err
	}
	return b, b.release, nil
}

func knownFormats(formats map[string]logBuild) string {
	names := make([]string, 0, len(formats))
	for name := range formats {
		names = append(names, name)
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}
