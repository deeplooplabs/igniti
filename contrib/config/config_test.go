package config_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/config"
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

// ---- YAML 占位符 ${VAR} / ${VAR:-默认值} ----

// phConfig 没有 env tag：只验证占位符通道，不与 tag 通道混在一起。
type phConfig struct {
	HTTPAddr string        `yaml:"http_addr"`
	Timeout  time.Duration `yaml:"timeout"`
	Debug    bool          `yaml:"debug"`
	Ratio    float64       `yaml:"ratio"`
	Brokers  []string      `yaml:"brokers"`
	Name     string        `yaml:"name"`
	Label    string        `yaml:"label"`
	Note     string        `yaml:"note"`
	Bare     string        `yaml:"bare"`
}

func TestLoad_Placeholders(t *testing.T) {
	t.Setenv("IGNITI_PH_ADDR", ":7070")
	t.Setenv("IGNITI_PH_TIMEOUT", "30s")
	t.Setenv("IGNITI_PH_DEBUG", "true")
	t.Setenv("IGNITI_PH_RATIO", "0.5")
	t.Setenv("IGNITI_PH_NUM", "8080")
	t.Setenv("IGNITI_PH_NULL", "null")
	t.Setenv("IGNITI_PH_B1", "a:9092")
	t.Setenv("IGNITI_PH_B2", "b:9092")
	t.Setenv("IGNITI_PH_INDIRECT", "${IGNITI_PH_ADDR}") // 环境变量的值里带占位符：不得再次展开
	t.Setenv("IGNITI_PH_PW", "a: b #c [x] *y")          // 文本替换会把 ": " 当键值分隔、把 " #" 当注释

	path := writeFile(t, "config.yaml", strings.Join([]string{
		`http_addr: ${IGNITI_PH_ADDR}`,      // 裸值
		`timeout: ${IGNITI_PH_TIMEOUT:-5s}`, // 已设置 → 取变量
		`debug: ${IGNITI_PH_DEBUG}`,         // 裸值 → bool
		`ratio: ${IGNITI_PH_RATIO}`,         // 裸值 → float
		`name: "${IGNITI_PH_NUM}"`,          // 带引号 → 字符串 "8080"
		`label: "${IGNITI_PH_NULL}"`,        // 带引号 → 字符串 "null"，不是 YAML null
		`brokers:`,
		`  - ${IGNITI_PH_B1}`,
		`  - ${IGNITI_PH_B2}`,
		`note: "esc $${IGNITI_PH_ADDR} ind ${IGNITI_PH_INDIRECT}"`, // 转义 + 值内组合
		`bare: ${IGNITI_PH_PW}`,                                    // 裸值里的 YAML 特殊字符原样保留，不会重新解析
	}, "\n"))

	cfg, err := config.Load(phConfig{}, config.WithFile(path))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	want := phConfig{
		HTTPAddr: ":7070",
		Timeout:  30 * time.Second,
		Debug:    true,
		Ratio:    0.5,
		Brokers:  []string{"a:9092", "b:9092"},
		Name:     "8080",
		Label:    "null",
		Note:     "esc ${IGNITI_PH_ADDR} ind ${IGNITI_PH_ADDR}",
		Bare:     "a: b #c [x] *y",
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Errorf("Load() =\n%+v\nwant\n%+v", cfg, want)
	}
}

func TestLoad_PlaceholderDefaults(t *testing.T) {
	t.Setenv("IGNITI_PH_EMPTY", "") // 空串也算未设置（与 shell 的 ${VAR:-default} 一致）
	path := writeFile(t, "config.yaml", strings.Join([]string{
		`http_addr: ${IGNITI_PH_MISSING:-:6060}`, // 未设置 → 默认值
		`timeout: ${IGNITI_PH_EMPTY:-5s}`,        // 空串 → 默认值
		`name: ${IGNITI_PH_EMPTY:-}`,             // 默认值可以就是空串
	}, "\n"))

	cfg, err := config.Load(phConfig{Timeout: time.Minute}, config.WithFile(path))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.HTTPAddr != ":6060" || cfg.Timeout != 5*time.Second || cfg.Name != "" {
		t.Errorf("Load() = %+v", cfg)
	}
}

// 只有注释里出现 ${ 也走展开路径：不影响值，报错行号仍是原文的。
func TestLoad_PlaceholderOnlyInComment(t *testing.T) {
	path := writeFile(t, "config.yaml", strings.Join([]string{
		`# ${IGNITI_PH_MISSING} 只是注释，不会被展开`,
		``,
		`http_addr: ":8080"`,
	}, "\n"))
	cfg, err := config.Load(phConfig{}, config.WithFile(path))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
	}

	path = writeFile(t, "config.yaml", strings.Join([]string{
		`# ${IGNITI_PH_MISSING} 只是注释`,
		``,
		`http_adddr: ":1"`,
	}, "\n"))
	if _, err := config.Load(phConfig{}, config.WithFile(path)); err == nil || !strings.Contains(err.Error(), "line 3: field http_adddr not found") {
		t.Errorf("Load() = %v, want line 3 的未知键错误", err)
	}
}

func TestLoad_PlaceholderUnsetIsError(t *testing.T) {
	path := writeFile(t, "config.yaml", strings.Join([]string{
		`http_addr: ":8080"`,         // 1
		``,                           // 2
		`timeout: 5s`,                // 3
		``,                           // 4
		`name: ${IGNITI_PH_MISSING}`, // 5
	}, "\n"))

	_, err := config.Load(phConfig{}, config.WithFile(path))
	want := "config: parse " + path + ": line 5: env IGNITI_PH_MISSING is not set (use ${IGNITI_PH_MISSING:-default} to provide a fallback)"
	if err == nil || err.Error() != want {
		t.Errorf("Load() = %v\nwant %s", err, want)
	}
}

// 未知键检查要把展开后的树重新序列化（会删空行、改缩进），报错行号必须换算回原文。
func TestLoad_PlaceholdersKeepOriginalLineNumbers(t *testing.T) {
	t.Setenv("IGNITI_PH_ADDR", ":7070")
	t.Setenv("IGNITI_PH_BAD", "abc")
	path := writeFile(t, "config.yaml", strings.Join([]string{
		`note: |`,                   // 1 多行块标量
		`  line one`,                // 2
		`  ${IGNITI_PH_ADDR}`,       // 3 块里的占位符
		``,                          // 4 空行：重新序列化会删掉
		`timeout: ${IGNITI_PH_BAD}`, // 5 展开后类型错误
		`brokers: ["a", "b"]`,       // 6 流式序列（重新序列化可能折行）
		``,                          // 7
		`http_adddr: ":1"`,          // 8 拼错的键
	}, "\n"))

	_, err := config.Load(phConfig{}, config.WithFile(path))
	if err == nil {
		t.Fatal("Load() = nil, want 类型错误 + 未知键错误")
	}
	for _, want := range []string{"line 5: cannot unmarshal !!str `abc` into time.Duration", "line 8: field http_adddr not found"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err 缺 %q，实际：\n%v", want, err)
		}
	}
	for _, drifted := range []string{"line 3:", "line 5: field", "line 6: field"} {
		// 未换算的话会报 line 3（timeout）与 line 5（http_adddr）
		if strings.Contains(err.Error(), drifted) {
			t.Errorf("err 含未换算回原文的行号 %q，实际：\n%v", drifted, err)
		}
	}
}

type anchoredConfig struct {
	Base   phConfig `yaml:"base"`
	Copy   phConfig `yaml:"copy"`
	Merged phConfig `yaml:"merged"`
}

func TestLoad_PlaceholdersAnchorsAndMerge(t *testing.T) {
	t.Setenv("IGNITI_PH_ADDR", ":7070")
	path := writeFile(t, "config.yaml", strings.Join([]string{
		`base: &base`,
		`  http_addr: "${IGNITI_PH_ADDR}"`,
		`  timeout: ${IGNITI_PH_MISSING:-1s}`,
		`copy: *base`,
		`merged:`,
		`  <<: *base`,
		`  debug: true`,
	}, "\n"))

	cfg, err := config.Load(anchoredConfig{}, config.WithFile(path))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	for name, c := range map[string]phConfig{"base": cfg.Base, "copy": cfg.Copy, "merged": cfg.Merged} {
		if c.HTTPAddr != ":7070" || c.Timeout != time.Second {
			t.Errorf("%s = %+v", name, c)
		}
	}
	if !cfg.Merged.Debug {
		t.Errorf("merge 之后自身的键应保留：%+v", cfg.Merged)
	}
}

// 键不展开：键变了结构就变了。
func TestLoad_PlaceholdersDoNotExpandKeys(t *testing.T) {
	t.Setenv("IGNITI_PH_ADDR", ":7070")
	path := writeFile(t, "config.yaml", "\"${IGNITI_PH_ADDR}\": \":7070\"\n")

	_, err := config.Load(phConfig{}, config.WithFile(path))
	if err == nil || !strings.Contains(err.Error(), `line 1: field ${IGNITI_PH_ADDR} not found`) {
		t.Errorf("Load() = %v, want line 1 的未知键错误（键名字面量）", err)
	}
}

func TestLoad_PlaceholderWithoutEnvIsError(t *testing.T) {
	t.Setenv("IGNITI_PH_ADDR", ":7070")
	path := writeFile(t, "config.yaml", "http_addr: ${IGNITI_PH_ADDR}\n")

	_, err := config.Load(phConfig{}, config.WithFile(path), config.WithoutEnv())
	if err == nil || !strings.Contains(err.Error(), "line 1: placeholder ${IGNITI_PH_ADDR} used but WithoutEnv() is set") {
		t.Errorf("Load() = %v, want WithoutEnv 拒绝占位符", err)
	}

	// 转义不读环境变量，WithoutEnv 下照常可用。
	path = writeFile(t, "config.yaml", `name: "$${IGNITI_PH_ADDR}"`+"\n")
	cfg, err := config.Load(phConfig{}, config.WithFile(path), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.Name != "${IGNITI_PH_ADDR}" {
		t.Errorf("Name = %q, want 字面量 ${IGNITI_PH_ADDR}", cfg.Name)
	}
}

func TestYAMLDecoder_Placeholders(t *testing.T) {
	t.Setenv("IGNITI_PH_ADDR", ":7070")
	decode := config.YAMLDecoder[phConfig]()

	cfg, err := decode([]byte("http_addr: ${IGNITI_PH_ADDR}\n"))
	if err != nil {
		t.Fatalf("decode() = %v", err)
	}
	if cfg.HTTPAddr != ":7070" {
		t.Errorf("HTTPAddr = %q, want :7070", cfg.HTTPAddr)
	}
	if _, err := decode([]byte("http_addr: ${IGNITI_PH_MISSING}\n")); err == nil || !strings.Contains(err.Error(), "line 1: env IGNITI_PH_MISSING is not set") {
		t.Errorf("decode() = %v, want 未设置错误", err)
	}
}

// ---- env tag 的指针形状 ----

type ptrConfig struct {
	Limit *int      `yaml:"limit" env:"IGNITI_PT_LIMIT"`
	Debug *bool     `yaml:"debug" env:"IGNITI_PT_DEBUG"`
	Name  *string   `yaml:"name"  env:"IGNITI_PT_NAME"`
	Block *ptrBlock `yaml:"block"`
}

type ptrBlock struct {
	Enabled *bool `yaml:"enabled" env:"IGNITI_PT_BLOCK_ENABLED"`
	Max     int   `yaml:"max"     env:"IGNITI_PT_BLOCK_MAX"`
}

func TestLoad_EnvPointerScalars(t *testing.T) {
	t.Setenv("IGNITI_PT_LIMIT", "42")
	t.Setenv("IGNITI_PT_DEBUG", "false")
	t.Setenv("IGNITI_PT_NAME", "from-env")

	t.Run("nil 指针：环境变量设置即分配", func(t *testing.T) {
		cfg, err := config.Load(ptrConfig{})
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if cfg.Limit == nil || *cfg.Limit != 42 || cfg.Debug == nil || *cfg.Debug || cfg.Name == nil || *cfg.Name != "from-env" {
			t.Errorf("Load() = %+v（Limit=%v Debug=%v Name=%v）", cfg, cfg.Limit, cfg.Debug, cfg.Name)
		}
	})

	t.Run("非 nil 指针：新分配，不穿透写 defaults 共享的目标", func(t *testing.T) {
		shared := 1
		cfg, err := config.Load(ptrConfig{Limit: &shared})
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if cfg.Limit == nil || *cfg.Limit != 42 || shared != 1 || cfg.Limit == &shared {
			t.Errorf("*Limit = %v, shared = %d, same alloc = %v", cfg.Limit, shared, cfg.Limit == &shared)
		}
	})
}

func TestLoad_EnvPointerScalarsUnsetKeepsFileValue(t *testing.T) {
	path := writeFile(t, "config.yaml", "limit: 7\ndebug: true\n")
	cfg, err := config.Load(ptrConfig{}, config.WithFile(path))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.Limit == nil || *cfg.Limit != 7 || cfg.Debug == nil || !*cfg.Debug || cfg.Name != nil {
		t.Errorf("Load() = %+v（Limit=%v Debug=%v Name=%v）", cfg, cfg.Limit, cfg.Debug, cfg.Name)
	}
}

func TestLoad_EnvPointerBlock(t *testing.T) {
	t.Setenv("IGNITI_PT_BLOCK_ENABLED", "false")
	t.Setenv("IGNITI_PT_BLOCK_MAX", "5")

	t.Run("nil 块：环境变量不能凭空激活", func(t *testing.T) {
		cfg, err := config.Load(ptrConfig{})
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if cfg.Block != nil {
			t.Errorf("Block = %+v, want nil", cfg.Block)
		}
	})

	t.Run("文件种下块：叶子被环境变量覆盖", func(t *testing.T) {
		path := writeFile(t, "config.yaml", "block:\n  enabled: true\n  max: 1\n")
		cfg, err := config.Load(ptrConfig{}, config.WithFile(path))
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if cfg.Block == nil || cfg.Block.Enabled == nil || *cfg.Block.Enabled || cfg.Block.Max != 5 {
			t.Errorf("Block = %+v（Enabled=%v）", cfg.Block, cfg.Block.Enabled)
		}
	})

	t.Run("默认值种下块：叶子同样可被覆盖", func(t *testing.T) {
		cfg, err := config.Load(ptrConfig{Block: &ptrBlock{Max: 1}})
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if cfg.Block == nil || cfg.Block.Max != 5 || cfg.Block.Enabled == nil || *cfg.Block.Enabled {
			t.Errorf("Block = %+v（Enabled=%v）", cfg.Block, cfg.Block.Enabled)
		}
	})
}

func TestLoad_EnvPointerBlockUnsetKeepsFileValues(t *testing.T) {
	path := writeFile(t, "config.yaml", "block:\n  enabled: true\n  max: 1\n")
	cfg, err := config.Load(ptrConfig{}, config.WithFile(path))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.Block == nil || cfg.Block.Enabled == nil || !*cfg.Block.Enabled || cfg.Block.Max != 1 {
		t.Errorf("Block = %+v（Enabled=%v）", cfg.Block, cfg.Block.Enabled)
	}
}

// 指向结构体的指针没有字符串形态：挂在它上面的 env tag 是误用，报错而不是静默忽略。
func TestLoad_EnvTagOnPointerBlockIsError(t *testing.T) {
	t.Setenv("IGNITI_PT_BLOCK", "1")
	_, err := config.Load(struct {
		Block *ptrBlock `yaml:"block" env:"IGNITI_PT_BLOCK"`
	}{})
	want := "config: env IGNITI_PT_BLOCK: unsupported kind struct"
	if err == nil || err.Error() != want {
		t.Errorf("Load() = %v\nwant %s", err, want)
	}
}
