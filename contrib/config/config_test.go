package config_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/config"
)

type appConfig struct {
	HTTPAddr string        `yaml:"http_addr" json:"http_addr" env:"APP_HTTP_ADDR"`
	Timeout  time.Duration `yaml:"timeout"   json:"timeout"   env:"APP_TIMEOUT"`
	Debug    bool          `yaml:"debug"     json:"debug"     env:"APP_DEBUG"`
	Brokers  []string      `yaml:"brokers"   json:"brokers"   env:"APP_BROKERS"`
	Secret   string        `yaml:"secret"    json:"secret"    env:"APP_SECRET,required"`
}

func writeFile(t *testing.T, name, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("WriteFile() = %v", err)
	}
	return path
}

func TestLoad_DefaultsOnly(t *testing.T) {
	t.Setenv("APP_SECRET", "s3cret")

	cfg, err := config.Load(appConfig{HTTPAddr: ":8080", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.Timeout != 5*time.Second {
		t.Errorf("默认值应保留：%+v", cfg)
	}
}

func TestLoad_PriorityFileOverDefaultsEnvOverFile(t *testing.T) {
	t.Setenv("APP_SECRET", "s3cret")
	t.Setenv("APP_HTTP_ADDR", ":9090") // env 覆盖文件
	t.Setenv("APP_TIMEOUT", "30s")
	t.Setenv("APP_DEBUG", "true")
	t.Setenv("APP_BROKERS", "a:9092, b:9092")

	path := writeFile(t, "config.yaml", "http_addr: \":7070\"\ntimeout: 10s\n")

	cfg, err := config.Load(appConfig{HTTPAddr: ":8080", Timeout: time.Second}, config.WithFile(path))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.HTTPAddr != ":9090" {
		t.Errorf("HTTPAddr = %q, want :9090（env > file）", cfg.HTTPAddr)
	}
	if cfg.Timeout != 30*time.Second {
		t.Errorf("Timeout = %v, want 30s（env 解析 duration）", cfg.Timeout)
	}
	if !cfg.Debug {
		t.Error("Debug 应为 true")
	}
	if len(cfg.Brokers) != 2 || cfg.Brokers[0] != "a:9092" || cfg.Brokers[1] != "b:9092" {
		t.Errorf("Brokers = %v, want [a:9092 b:9092]", cfg.Brokers)
	}
}

func TestLoad_UnknownFileKeyIsError(t *testing.T) {
	t.Setenv("APP_SECRET", "s3cret")
	path := writeFile(t, "config.yaml", "http_adddr: \":8080\"\n")

	if _, err := config.Load(appConfig{}, config.WithFile(path)); err == nil {
		t.Fatal("Load() = nil, want 未知键错误（拼错 key 绝不静默 noop）")
	}
}

func TestLoad_RequiredEnvMissing(t *testing.T) {
	os.Unsetenv("APP_SECRET")
	if _, err := config.Load(appConfig{}); err == nil {
		t.Fatal("Load() = nil, want required env 错误")
	}
}

func TestLoad_MissingFileIsError(t *testing.T) {
	t.Setenv("APP_SECRET", "s3cret")
	if _, err := config.Load(appConfig{}, config.WithFile(filepath.Join(t.TempDir(), "nope.yaml"))); err == nil {
		t.Fatal("Load() = nil, want 文件不存在错误")
	}
}

func TestLoad_JSONFile(t *testing.T) {
	t.Setenv("APP_SECRET", "s3cret")
	path := writeFile(t, "config.json", `{"http_addr":":6060"}`)

	cfg, err := config.Load(appConfig{}, config.WithFile(path))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.HTTPAddr != ":6060" {
		t.Errorf("HTTPAddr = %q, want :6060", cfg.HTTPAddr)
	}
}

func TestStore_GetSetOnChange(t *testing.T) {
	s := config.NewStore(appConfig{HTTPAddr: ":8080"})

	var mu sync.Mutex
	var seen []string
	cancel := s.OnChange(func(old, new appConfig) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, old.HTTPAddr+"->"+new.HTTPAddr)
	})

	s.Set(appConfig{HTTPAddr: ":9090"})
	if got := s.Get().HTTPAddr; got != ":9090" {
		t.Errorf("Get() = %q, want :9090", got)
	}
	if s.Version() != 1 {
		t.Errorf("Version() = %d, want 1", s.Version())
	}

	cancel()
	s.Set(appConfig{HTTPAddr: ":7070"})

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 || seen[0] != ":8080->:9090" {
		t.Errorf("订阅记录 = %v, want 只收到一次 :8080->:9090", seen)
	}
}

func TestWatchUnit_AppliesValidatedUpdate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("http_addr: \":8080\"\n"), 0o600); err != nil {
		t.Fatalf("WriteFile() = %v", err)
	}

	store := config.NewStore(appConfig{HTTPAddr: ":0000"})
	validate := func(c appConfig) error {
		if c.HTTPAddr == "" {
			return errors.New("http_addr must not be empty")
		}
		return nil
	}

	var errsMu sync.Mutex
	var watchErrs []error
	src, err := config.NewFileSource(path,
		config.WithPollInterval(10*time.Millisecond),
		config.WithOnError(func(err error) {
			errsMu.Lock()
			defer errsMu.Unlock()
			watchErrs = append(watchErrs, err)
		}),
	)
	if err != nil {
		t.Fatalf("NewFileSource() = %v", err)
	}
	unit := config.WatchUnit(store, src, config.YAMLDecoder[appConfig](), validate)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- unit.Run(ctx) }()

	// 先等 watcher 建立基线 mtime（至少 3 个轮询间隔），否则基线可能落在下面这次写入之后，
	// 这次写入永远不会被重新校验（mtime 不再变化）。
	time.Sleep(30 * time.Millisecond)

	// 写一个非法配置：校验失败，快照不应变化
	if err := os.WriteFile(path, []byte("http_addr: \"\"\n"), 0o600); err != nil {
		t.Fatalf("WriteFile() = %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	if got := store.Get().HTTPAddr; got != ":0000" {
		t.Errorf("校验失败时快照不应变化，实际 %q", got)
	}

	// 写合法配置：应被应用
	if err := os.WriteFile(path, []byte("http_addr: \":9090\"\n"), 0o600); err != nil {
		t.Fatalf("WriteFile() = %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for store.Get().HTTPAddr != ":9090" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := store.Get().HTTPAddr; got != ":9090" {
		t.Fatalf("合法配置未被应用，HTTPAddr = %q", got)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if err := unit.Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown() = %v, want nil", err)
	}

	// OnError 是异步回调，带 deadline 轮询等待（最多 2s）。
	deadline = time.Now().Add(2 * time.Second)
	for {
		errsMu.Lock()
		n := len(watchErrs)
		errsMu.Unlock()
		if n > 0 {
			break
		}
		if !time.Now().Before(deadline) {
			t.Error("校验失败应通过 OnError 上报")
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
}
