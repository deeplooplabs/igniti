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

	"github.com/deeplooplabs/orbit/contrib/config"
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
	go func() { done <- unit.Up(ctx) }()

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
	if err := unit.Down(context.Background()); err != nil {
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
	t.Setenv("ORBIT_PH_ADDR", ":7070")
	t.Setenv("ORBIT_PH_TIMEOUT", "30s")
	t.Setenv("ORBIT_PH_DEBUG", "true")
	t.Setenv("ORBIT_PH_RATIO", "0.5")
	t.Setenv("ORBIT_PH_NUM", "8080")
	t.Setenv("ORBIT_PH_NULL", "null")
	t.Setenv("ORBIT_PH_B1", "a:9092")
	t.Setenv("ORBIT_PH_B2", "b:9092")
	t.Setenv("ORBIT_PH_INDIRECT", "${ORBIT_PH_ADDR}") // 环境变量的值里带占位符：不得再次展开
	t.Setenv("ORBIT_PH_PW", "a: b #c [x] *y")         // 文本替换会把 ": " 当键值分隔、把 " #" 当注释

	path := writeFile(t, "config.yaml", strings.Join([]string{
		`http_addr: ${ORBIT_PH_ADDR}`,      // 裸值
		`timeout: ${ORBIT_PH_TIMEOUT:-5s}`, // 已设置 → 取变量
		`debug: ${ORBIT_PH_DEBUG}`,         // 裸值 → bool
		`ratio: ${ORBIT_PH_RATIO}`,         // 裸值 → float
		`name: "${ORBIT_PH_NUM}"`,          // 带引号 → 字符串 "8080"
		`label: "${ORBIT_PH_NULL}"`,        // 带引号 → 字符串 "null"，不是 YAML null
		`brokers:`,
		`  - ${ORBIT_PH_B1}`,
		`  - ${ORBIT_PH_B2}`,
		`note: "esc $${ORBIT_PH_ADDR} ind ${ORBIT_PH_INDIRECT}"`, // 转义 + 值内组合
		`bare: ${ORBIT_PH_PW}`,                                   // 裸值里的 YAML 特殊字符原样保留，不会重新解析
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
		Note:     "esc ${ORBIT_PH_ADDR} ind ${ORBIT_PH_ADDR}",
		Bare:     "a: b #c [x] *y",
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Errorf("Load() =\n%+v\nwant\n%+v", cfg, want)
	}
}

func TestLoad_PlaceholderDefaults(t *testing.T) {
	t.Setenv("ORBIT_PH_EMPTY", "") // 空串也算未设置（与 shell 的 ${VAR:-default} 一致）
	path := writeFile(t, "config.yaml", strings.Join([]string{
		`http_addr: ${ORBIT_PH_MISSING:-:6060}`, // 未设置 → 默认值
		`timeout: ${ORBIT_PH_EMPTY:-5s}`,        // 空串 → 默认值
		`name: ${ORBIT_PH_EMPTY:-}`,             // 默认值可以就是空串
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
		`# ${ORBIT_PH_MISSING} 只是注释，不会被展开`,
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
		`# ${ORBIT_PH_MISSING} 只是注释`,
		``,
		`http_adddr: ":1"`,
	}, "\n"))
	if _, err := config.Load(phConfig{}, config.WithFile(path)); err == nil || !strings.Contains(err.Error(), "line 3: field http_adddr not found") {
		t.Errorf("Load() = %v, want line 3 的未知键错误", err)
	}
}

func TestLoad_PlaceholderUnsetIsError(t *testing.T) {
	path := writeFile(t, "config.yaml", strings.Join([]string{
		`http_addr: ":8080"`,        // 1
		``,                          // 2
		`timeout: 5s`,               // 3
		``,                          // 4
		`name: ${ORBIT_PH_MISSING}`, // 5
	}, "\n"))

	_, err := config.Load(phConfig{}, config.WithFile(path))
	want := "config: parse " + path + ": line 5: env ORBIT_PH_MISSING is not set (use ${ORBIT_PH_MISSING:-default} to provide a fallback)"
	if err == nil || err.Error() != want {
		t.Errorf("Load() = %v\nwant %s", err, want)
	}
}

// 未知键检查要把展开后的树重新序列化（会删空行、改缩进），报错行号必须换算回原文。
func TestLoad_PlaceholdersKeepOriginalLineNumbers(t *testing.T) {
	t.Setenv("ORBIT_PH_ADDR", ":7070")
	t.Setenv("ORBIT_PH_BAD", "abc")
	path := writeFile(t, "config.yaml", strings.Join([]string{
		`note: |`,                  // 1 多行块标量
		`  line one`,               // 2
		`  ${ORBIT_PH_ADDR}`,       // 3 块里的占位符
		``,                         // 4 空行：重新序列化会删掉
		`timeout: ${ORBIT_PH_BAD}`, // 5 展开后类型错误
		`brokers: ["a", "b"]`,      // 6 流式序列（重新序列化可能折行）
		``,                         // 7
		`http_adddr: ":1"`,         // 8 拼错的键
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
	t.Setenv("ORBIT_PH_ADDR", ":7070")
	path := writeFile(t, "config.yaml", strings.Join([]string{
		`base: &base`,
		`  http_addr: "${ORBIT_PH_ADDR}"`,
		`  timeout: ${ORBIT_PH_MISSING:-1s}`,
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
	t.Setenv("ORBIT_PH_ADDR", ":7070")
	path := writeFile(t, "config.yaml", "\"${ORBIT_PH_ADDR}\": \":7070\"\n")

	_, err := config.Load(phConfig{}, config.WithFile(path))
	if err == nil || !strings.Contains(err.Error(), `line 1: field ${ORBIT_PH_ADDR} not found`) {
		t.Errorf("Load() = %v, want line 1 的未知键错误（键名字面量）", err)
	}
}

func TestLoad_PlaceholderWithoutEnvIsError(t *testing.T) {
	t.Setenv("ORBIT_PH_ADDR", ":7070")
	path := writeFile(t, "config.yaml", "http_addr: ${ORBIT_PH_ADDR}\n")

	_, err := config.Load(phConfig{}, config.WithFile(path), config.WithoutEnv())
	if err == nil || !strings.Contains(err.Error(), "line 1: placeholder ${ORBIT_PH_ADDR} used but WithoutEnv() is set") {
		t.Errorf("Load() = %v, want WithoutEnv 拒绝占位符", err)
	}

	// 转义不读环境变量，WithoutEnv 下照常可用。
	path = writeFile(t, "config.yaml", `name: "$${ORBIT_PH_ADDR}"`+"\n")
	cfg, err := config.Load(phConfig{}, config.WithFile(path), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.Name != "${ORBIT_PH_ADDR}" {
		t.Errorf("Name = %q, want 字面量 ${ORBIT_PH_ADDR}", cfg.Name)
	}
}

func TestYAMLDecoder_Placeholders(t *testing.T) {
	t.Setenv("ORBIT_PH_ADDR", ":7070")
	decode := config.YAMLDecoder[phConfig]()

	cfg, err := decode([]byte("http_addr: ${ORBIT_PH_ADDR}\n"))
	if err != nil {
		t.Fatalf("decode() = %v", err)
	}
	if cfg.HTTPAddr != ":7070" {
		t.Errorf("HTTPAddr = %q, want :7070", cfg.HTTPAddr)
	}
	if _, err := decode([]byte("http_addr: ${ORBIT_PH_MISSING}\n")); err == nil || !strings.Contains(err.Error(), "line 1: env ORBIT_PH_MISSING is not set") {
		t.Errorf("decode() = %v, want 未设置错误", err)
	}
}

// ---- 解码期的 panic 转成错误 ----

// yaml.v3 对自相矛盾的 struct tag 直接 panic 而不是返回解码错误。
// 内联字段与外层字段声明了同一个键：
type inlineDupConfig struct {
	inlinePart `yaml:",inline"`
	Logging    struct {
		Level string `yaml:"level"`
	} `yaml:"logging"`
}

type inlinePart struct {
	Logging struct {
		Level string `yaml:"level"`
	} `yaml:"logging"`
}

// ",inline" 标在了非 struct / map 字段上：
type inlineScalarConfig struct {
	Level int `yaml:"level"`
	X     int `yaml:",inline"`
}

type panickyJSONConfig struct{}

func (*panickyJSONConfig) UnmarshalJSON([]byte) error { panic("boom in UnmarshalJSON") }

func TestLoad_DecodePanicBecomesError(t *testing.T) {
	cases := []struct {
		name    string
		file    string
		body    string
		load    func(path string) error
		wantMsg string
	}{
		{
			name: "yaml 内联字段与外层字段同键",
			file: "config.yaml",
			body: "logging:\n  level: debug\n",
			load: func(path string) error {
				_, err := config.Load(inlineDupConfig{}, config.WithFile(path))
				return err
			},
			wantMsg: "decode panicked: duplicated key 'logging' in struct config_test.inlineDupConfig",
		},
		{
			name: "yaml inline 标在标量字段上",
			file: "config.yaml",
			body: "level: 1\n",
			load: func(path string) error {
				_, err := config.Load(inlineScalarConfig{}, config.WithFile(path))
				return err
			},
			wantMsg: "decode panicked: option ,inline may only be used on a struct or map field",
		},
		{
			name: "自定义 UnmarshalJSON 里 panic",
			file: "config.json",
			body: `{}`,
			load: func(path string) error {
				_, err := config.Load(panickyJSONConfig{}, config.WithFile(path))
				return err
			},
			wantMsg: "decode panicked: boom in UnmarshalJSON",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path := writeFile(t, c.file, c.body)

			// 直接断言：panic 会让测试直接失败，说明没被转成错误。
			err := c.load(path)
			if err == nil {
				t.Fatalf("load() = nil, want error")
			}
			if !strings.HasPrefix(err.Error(), "config: parse "+path+": "+c.wantMsg) {
				t.Errorf("Load() = %q\nwant 前缀 %q", err, "config: parse "+path+": "+c.wantMsg)
			}
			if !strings.Contains(err.Error(), "goroutine ") {
				t.Errorf("Load() = %q, want 带堆栈（定位自定义方法里的 panic）", err)
			}
		})
	}
}

func TestYAMLDecoder_DecodePanicBecomesError(t *testing.T) {
	decode := config.YAMLDecoder[inlineDupConfig]()

	_, err := decode([]byte("logging:\n  level: debug\n"))
	if err == nil || !strings.HasPrefix(err.Error(), "config: parse yaml: decode panicked: duplicated key 'logging' in struct config_test.inlineDupConfig") {
		t.Errorf("decode() = %v, want panic 转成的错误", err)
	}
}

// ---- env tag 的指针形状 ----

type ptrConfig struct {
	Limit *int      `yaml:"limit" env:"ORBIT_PT_LIMIT"`
	Debug *bool     `yaml:"debug" env:"ORBIT_PT_DEBUG"`
	Name  *string   `yaml:"name"  env:"ORBIT_PT_NAME"`
	Block *ptrBlock `yaml:"block"`
}

type ptrBlock struct {
	Enabled *bool `yaml:"enabled" env:"ORBIT_PT_BLOCK_ENABLED"`
	Max     int   `yaml:"max"     env:"ORBIT_PT_BLOCK_MAX"`
}

func TestLoad_EnvPointerScalars(t *testing.T) {
	t.Setenv("ORBIT_PT_LIMIT", "42")
	t.Setenv("ORBIT_PT_DEBUG", "false")
	t.Setenv("ORBIT_PT_NAME", "from-env")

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
	t.Setenv("ORBIT_PT_BLOCK_ENABLED", "false")
	t.Setenv("ORBIT_PT_BLOCK_MAX", "5")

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
	t.Setenv("ORBIT_PT_BLOCK", "1")
	_, err := config.Load(struct {
		Block *ptrBlock `yaml:"block" env:"ORBIT_PT_BLOCK"`
	}{})
	want := "config: env ORBIT_PT_BLOCK: unsupported kind struct"
	if err == nil || err.Error() != want {
		t.Errorf("Load() = %v\nwant %s", err, want)
	}
}

// ---- env tag 的可达范围：内嵌结构体与非 struct 的 T ----

type embedLeaf struct {
	Level  string `yaml:"level" env:"ORBIT_EM_LEVEL"`
	DSN    string `yaml:"dsn" env:"ORBIT_EM_DSN"`
	Region string `yaml:"region" env:"ORBIT_EM_REGION"` // 整个测试都不设置它：环境变量未设置时保留文件值
}

// EmbedLeafExported 只有类型名是导出的：内嵌字段因此可写，一直都能被环境变量覆盖，是对照组。
type EmbedLeafExported struct {
	Level  string `yaml:"level" env:"ORBIT_EM_LEVEL"`
	DSN    string `yaml:"dsn" env:"ORBIT_EM_DSN"`
	Region string `yaml:"region" env:"ORBIT_EM_REGION"`
}

type embedViaUnexported struct {
	embedLeaf `yaml:",inline"` // 未导出类型的内嵌字段：字段自身只读，导出的子字段可写
	Name      string           `yaml:"name" env:"ORBIT_EM_NAME"`
	secret    string           `yaml:"-" env:"ORBIT_EM_SECRET"` // 普通未导出字段：写不了，跳过
}

type embedViaExported struct {
	EmbedLeafExported `yaml:",inline"`
	Name              string `yaml:"name" env:"ORBIT_EM_NAME"`
}

type embedViaPointer struct {
	*embedLeaf `yaml:",inline"`
}

func TestLoad_EnvTagReachesUnexportedEmbeddedStruct(t *testing.T) {
	t.Setenv("ORBIT_EM_LEVEL", "debug")
	t.Setenv("ORBIT_EM_DSN", "from-env")
	t.Setenv("ORBIT_EM_NAME", "app")
	t.Setenv("ORBIT_EM_SECRET", "leaked")

	t.Run("没有配置文件", func(t *testing.T) {
		cfg, err := config.Load(embedViaUnexported{})
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if cfg.embedLeaf != (embedLeaf{Level: "debug", DSN: "from-env"}) || cfg.Name != "app" {
			t.Errorf("Load() = %+v（embedLeaf=%+v Name=%q）", cfg, cfg.embedLeaf, cfg.Name)
		}
		if cfg.secret != "" {
			t.Errorf("未导出的普通字段不应被写入：secret = %q", cfg.secret)
		}
	})

	t.Run("环境变量覆盖文件，未设置的保留文件值", func(t *testing.T) {
		path := writeFile(t, "config.yaml", "level: info\ndsn: from-file\nregion: eu\nname: file\n")
		cfg, err := config.Load(embedViaUnexported{}, config.WithFile(path))
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		want := embedLeaf{Level: "debug", DSN: "from-env", Region: "eu"}
		if cfg.embedLeaf != want || cfg.Name != "app" {
			t.Errorf("Load() = %+v（embedLeaf=%+v Name=%q）", cfg, cfg.embedLeaf, cfg.Name)
		}
	})

	t.Run("以指针内嵌：非 nil 时同样递归", func(t *testing.T) {
		cfg, err := config.Load(embedViaPointer{embedLeaf: &embedLeaf{}})
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if cfg.embedLeaf == nil || *cfg.embedLeaf != (embedLeaf{Level: "debug", DSN: "from-env"}) {
			t.Errorf("embedLeaf = %+v", cfg.embedLeaf)
		}
	})

	t.Run("以指针内嵌：nil 指针不凭空激活", func(t *testing.T) {
		cfg, err := config.Load(embedViaPointer{})
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if cfg.embedLeaf != nil {
			t.Errorf("embedLeaf = %+v, want nil", cfg.embedLeaf)
		}
	})

	t.Run("导出类型内嵌（对照）", func(t *testing.T) {
		cfg, err := config.Load(embedViaExported{})
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		if cfg.EmbedLeafExported != (EmbedLeafExported{Level: "debug", DSN: "from-env"}) || cfg.Name != "app" {
			t.Errorf("Load() = %+v", cfg)
		}
	})
}

// T 不是 struct 时没有字段可挂 env tag：返回错误，而不是让反射 panic。
func TestLoad_NonStructTIsError(t *testing.T) {
	path := writeFile(t, "config.yaml", "8080\n")
	tests := []struct {
		name string
		load func() (any, error)
		want string
	}{
		{"int", func() (any, error) { return config.Load(0) }, "config: T must be a struct, got int"},
		{"int with file", func() (any, error) { return config.Load(0, config.WithFile(path)) }, "config: T must be a struct, got int"},
		{"string", func() (any, error) { return config.Load("", config.WithFile(path)) }, "config: T must be a struct, got string"},
		{"slice", func() (any, error) { return config.Load([]string{}) }, "config: T must be a struct, got []string"},
		{"map", func() (any, error) { return config.Load(map[string]string{}) }, "config: T must be a struct, got map[string]string"},
		{"pointer to struct", func() (any, error) { return config.Load(&ptrConfig{}) }, "config: T must be a struct, got *config_test.ptrConfig"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.load()
			if err == nil || err.Error() != tt.want {
				t.Errorf("Load() error = %v\nwant %s", err, tt.want)
			}
		})
	}

	// WithoutEnv 不经过 env tag：非 struct 的 T 照旧只做文件解码（既有行为）。
	got, err := config.Load(0, config.WithFile(path), config.WithoutEnv())
	if err != nil || got != 8080 {
		t.Errorf("Load(0, WithFile, WithoutEnv) = %v, %v; want 8080, nil", got, err)
	}
}
