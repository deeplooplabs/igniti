package appconfig_test

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit/_examples/start/internal/appconfig"
	"github.com/deeplooplabs/orbit/_examples/start/internal/exampletest"
	"github.com/deeplooplabs/orbit/_examples/start/internal/kv"
	"github.com/deeplooplabs/orbit/contrib/config"
)

func TestDefaultStandsAlone(t *testing.T) {
	got, err := config.Load(appconfig.Default(), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load(Default()): %v", err)
	}
	assertSame(t, got, appconfig.Default())
}

// 仓库里的 config.yaml 就是 Default() 的文件形态：谁改了一边，这个测试提醒补另一边。
func TestConfigFileMatchesDefaults(t *testing.T) {
	got, err := config.Load(appconfig.Config{}, config.WithFile(filepath.Join("..", "..", "config.yaml")), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load(config.yaml): %v", err)
	}
	assertSame(t, got, appconfig.Default())
}

func TestConfigFileOverridesFieldByField(t *testing.T) {
	path := exampletest.WriteConfig(t, `
orbit:
  logging:
    level: debug
  server:
    http:
      addr: ":9000"
      idle_timeout: 60s
api:
  greeting: hi
`)
	got, err := config.Load(appconfig.Default(), config.WithFile(path), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.Orbit.Logging.Level != "debug" {
		t.Errorf("orbit.logging.level = %q, want debug", got.Orbit.Logging.Level)
	}
	if http := got.Orbit.Server.HTTP; http.Addr != ":9000" || http.IdleTimeout != time.Minute {
		t.Errorf("orbit.server.http = addr %q, idle_timeout %s; want :9000 and 60s", http.Addr, http.IdleTimeout)
	}
	if got.API.Greeting != "hi" {
		t.Errorf("api.greeting = %q, want hi", got.API.Greeting)
	}
	// 文件里没写的字段保留默认值。
	if got.Orbit.CloseTimeout != 5*time.Second || len(got.Orbit.Server.HTTP.Middlewares) != 4 {
		t.Errorf("defaults were not kept: close_timeout = %s, middlewares = %d", got.Orbit.CloseTimeout, len(got.Orbit.Server.HTTP.Middlewares))
	}
	assertSame(t, got.Orbit.Ops, appconfig.Default().Orbit.Ops)
}

// databases 是一张 map：文件里出现的库整体取代默认值里的同名库，不逐字段合并。
// 所以文件里要改一个库，就得把它写全——这里漏了 driver，启动时会被 sql starter 的校验拦下。
func TestConfigFileReplacesADatabaseWhole(t *testing.T) {
	path := exampletest.WriteConfig(t, `
orbit:
  data:
    databases:
      main:
        dsn: other
`)
	got, err := config.Load(appconfig.Default(), config.WithFile(path), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	main := got.Orbit.Data.Databases[kv.Main]
	if main.DSN != "other" || main.Driver != "" {
		t.Errorf("databases.main = %+v, want only the dsn from the file", main)
	}
	if main.Pool.MaxOpenConns != 0 || main.Pool.MaxIdleConns != 0 {
		t.Errorf("databases.main pool = %+v, want the zero pool: the file entry replaced the default one", main.Pool)
	}
	// 文件里没提到的库原样保留。
	assertSame(t, got.Orbit.Data.Databases[kv.Archive], appconfig.Default().Orbit.Data.Databases[kv.Archive])
}

// middlewares 不写 = 用默认链；显式写 [] = 一个都不装（空切片，不是 nil）。
func TestMiddlewaresOmittedVersusEmpty(t *testing.T) {
	omittedFile := exampletest.WriteConfig(t, `
orbit:
  server:
    http:
      addr: ":9000"
`)
	omitted, err := config.Load(appconfig.Default(), config.WithFile(omittedFile), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	assertSame(t, omitted.Orbit.Server.HTTP.Middlewares, appconfig.Default().Orbit.Server.HTTP.Middlewares)

	emptyFile := exampletest.WriteConfig(t, `
orbit:
  server:
    http:
      middlewares: []
`)
	empty, err := config.Load(appconfig.Default(), config.WithFile(emptyFile), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if mws := empty.Orbit.Server.HTTP.Middlewares; mws == nil || len(mws) != 0 {
		t.Errorf("middlewares = %#v, want an empty non-nil slice", mws)
	}
}

// 环境变量盖过文件。env tag 写在各段自己的结构体上：start.Config 内嵌、webstarter.Config 嵌在
// orbit.server.http 下面，ops.Config 嵌在 orbit.ops 下面，覆盖照样生效。
func TestEnvironmentOverridesConfig(t *testing.T) {
	t.Setenv("ORBIT_SERVER_HTTP_ADDR", "127.0.0.1:1")
	t.Setenv("EX_START_GREETING", "from env")
	t.Setenv("EX_START_OPS_ADDR", "127.0.0.1:2")

	got, err := appconfig.Load(exampletest.WriteConfig(t, "api:\n  greeting: from file\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.API.Greeting != "from env" {
		t.Errorf("api.greeting = %q, want it overridden by EX_START_GREETING", got.API.Greeting)
	}
	if got.Orbit.Server.HTTP.Addr != "127.0.0.1:1" {
		t.Errorf("orbit.server.http.addr = %q, want it overridden by ORBIT_SERVER_HTTP_ADDR", got.Orbit.Server.HTTP.Addr)
	}
	if got.Orbit.Ops.Addr != "127.0.0.1:2" {
		t.Errorf("orbit.ops.addr = %q, want it overridden by EX_START_OPS_ADDR", got.Orbit.Ops.Addr)
	}
}

func TestUnknownKeyIsRejected(t *testing.T) {
	path := exampletest.WriteConfig(t, "orbit:\n  loging:\n    level: debug\n")
	_, err := config.Load(appconfig.Default(), config.WithFile(path), config.WithoutEnv())
	if err == nil || !strings.Contains(err.Error(), "loging") {
		t.Errorf("Load error = %v, want it to name the unknown key", err)
	}
}

func assertSame(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("config mismatch\n got: %+v\nwant: %+v", got, want)
	}
}
