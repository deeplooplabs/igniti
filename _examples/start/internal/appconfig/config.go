// Package appconfig 是本服务的配置：应用把 start.Config 内嵌进自己的 orbit 段，各 starter 的段在同一个
// 结构体里并列声明，仍由 contrib/config 加载（严格解码、环境变量覆盖都不变）。
//
// 结构体就是配置文件的形状（本目录的 config.yaml 与 Default() 逐字段相同，有测试盯着）：
//
//	type Orbit struct {
//	    start.Config `yaml:",inline"` // logging / health / 四个关停预算
//	    Data         `yaml:"data"`    // data.databases → contrib/sql/starter
//	    Server       `yaml:"server"`  // server.http     → contrib/web/starter
//	    Ops          `yaml:"ops"`     // ops             → internal/ops（手写的 starter）
//	}
//
// 每一段的类型就是对应 starter 的 Config：装配层按类型在整份配置里找到它，应用不必在装配代码里
// 再指一次路径。往服务里加一个 starter，就是在这里并列加一段（字段类型是那个 starter 的 Config）、
// 在 config.yaml 里加几行、在 start.With 里声明它。
package appconfig

import (
	"time"

	"github.com/deeplooplabs/orbit/_examples/start/internal/api"
	"github.com/deeplooplabs/orbit/_examples/start/internal/kv"
	"github.com/deeplooplabs/orbit/_examples/start/internal/kvdriver"
	"github.com/deeplooplabs/orbit/_examples/start/internal/ops"
	"github.com/deeplooplabs/orbit/contrib/config"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
	"github.com/deeplooplabs/orbit/contrib/start"
	webstarter "github.com/deeplooplabs/orbit/contrib/web/starter"
)

// Config 是本服务的全部静态配置：整份交给 start.New，装配层在里面按类型找各个 starter 的配置段。
type Config struct {
	// Orbit 是 orbit 的配置段：装配层与各 starter 的段都在这里。
	Orbit Orbit `yaml:"orbit"`
	// API 是业务接口自己的配置段。
	API api.Config `yaml:"api"`
}

// Orbit 对应 YAML 的 orbit 段。start.Config 内嵌（yaml:",inline"）：它的 logging / health / 四个关停预算
// 直接写在 orbit 下，与各 starter 的段平级。
type Orbit struct {
	start.Config `yaml:",inline"`
	Data         Data       `yaml:"data"`
	Server       Server     `yaml:"server"`
	Ops          ops.Config `yaml:"ops"`
}

// Data 对应 orbit.data。
type Data struct {
	// Databases 对应 orbit.data.databases：键是库名，由应用自定，业务代码按它取库。
	Databases sqlstarter.Config `yaml:"databases"`
}

// Server 对应 orbit.server。
type Server struct {
	// HTTP 对应 orbit.server.http。
	HTTP webstarter.Config `yaml:"http"`
}

// Default 返回“clone 即跑”的默认配置，与 config.yaml 逐字段相同。用 Load 读取时它是合并的起点。
func Default() Config {
	return Config{
		Orbit: Orbit{
			Config: start.Config{
				Logging: start.LoggingConfig{Level: "info", Format: start.FormatText},
				Health:  start.HealthConfig{CheckTimeout: time.Second},
				// 关停预算；时长字段写 0 = 用内核默认值（drain_timeout 的默认值就是 0：摘流后不等待）。
				DrainTimeout:     0,
				DrainFuncTimeout: 3 * time.Second,
				ShutdownTimeout:  10 * time.Second,
				CloseTimeout:     5 * time.Second,
			},
			Data: Data{
				// 两个库、同一个（示例自带的内存）驱动：主库读写，归档库只读兜底。
				Databases: sqlstarter.Config{
					kv.Main: {
						Driver: kvdriver.Name,
						DSN:    "start-example-main",
						Pool:   sqlstarter.Pool{MaxOpenConns: 4, MaxIdleConns: 2},
					},
					kv.Archive: {
						Driver: kvdriver.Name,
						DSN:    "start-example-archive",
						Pool:   sqlstarter.Pool{MaxOpenConns: 2},
					},
				},
			},
			Server: Server{
				HTTP: webstarter.Config{
					Addr: "127.0.0.1:18085",
					Middlewares: []webstarter.Middleware{
						{RequestID: true},
						{AccessLog: true},
						{Recover: true},
						{MaxBody: &webstarter.MaxBodyConfig{Limit: 64 << 10}},
					},
					ReadHeaderTimeout: 5 * time.Second,
					IdleTimeout:       120 * time.Second,
				},
			},
			Ops: ops.Config{Addr: ops.DefaultAddr},
		},
		API: api.Config{Greeting: "hello, orbit"},
	}
}

// Load 读取配置：Default() 是起点，path 非空时叠加该文件，最后套环境变量。
// 优先级：代码默认值 < 配置文件 < 环境变量。path 由调用方显式传入（main 读完 CONFIG_FILE 交进来）：
// 本包不读环境变量、不搜索当前目录。
func Load(path string) (Config, error) {
	return config.Load(Default(), config.WithFile(path))
}
