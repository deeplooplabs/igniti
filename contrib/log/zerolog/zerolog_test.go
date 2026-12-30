package zerolog_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	rszerolog "github.com/rs/zerolog"

	ignitilog "github.com/deeplooplabs/igniti/contrib/builtin/log"
	ignitizerolog "github.com/deeplooplabs/igniti/contrib/log/zerolog"
)

var builders = []struct {
	name  string
	build func(ignitilog.Config) (slog.Handler, error)
}{
	{"json", ignitizerolog.JSON},
	{"console", ignitizerolog.Console},
}

// logValuer 是解析后才暴露值的属性。
type logValuer struct{}

func (logValuer) LogValue() slog.Value { return slog.StringValue("resolved") }

type flushWriter struct {
	bytes.Buffer
	flushes int
	err     error
}

func (w *flushWriter) Flush() error {
	w.flushes++
	return w.err
}

// newLogger 按 Config 经 ignitilog.NewHandler 构造 logger，输出写进 buf。
func newLogger(t *testing.T, build func(ignitilog.Config) (slog.Handler, error), cfg ignitilog.Config, buf *bytes.Buffer) *slog.Logger {
	t.Helper()
	cfg.Writer = buf
	h, _, err := ignitilog.NewHandler(build, cfg)
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	return slog.New(h)
}

// lastJSONLine 解析 buf 最后一行为 JSON 对象。
func lastJSONLine(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) == 0 || lines[len(lines)-1] == "" {
		t.Fatalf("no log output: %q", buf.String())
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &m); err != nil {
		t.Fatalf("parse JSON log line %q: %v", lines[len(lines)-1], err)
	}
	return m
}

func TestJSONFields(t *testing.T) {
	var buf bytes.Buffer
	ts := time.Date(2026, 12, 27, 19, 0, 0, 123456789, time.UTC)
	logger := newLogger(t, ignitizerolog.JSON, ignitilog.Config{Level: "info"}, &buf)

	logger.Debug("dropped")
	if buf.Len() != 0 {
		t.Fatalf("debug record written at info level: %q", buf.String())
	}

	logger.LogAttrs(context.Background(), slog.LevelInfo, "hello",
		slog.String("s", "v"),
		slog.Int("i", -3),
		slog.Uint64("u", 7),
		slog.Bool("b", true),
		slog.Float64("f", 1.5),
		slog.Duration("d", 1500*time.Millisecond),
		slog.Time("t", ts),
		slog.Any("err", errors.New("boom")),
		slog.Any("raw", []byte("hi")),
		slog.Group("g", slog.String("k", "v"), slog.Int("n", 1)),
		slog.Any("obj", struct {
			A int `json:"a"`
		}{A: 1}),
		slog.Any("lv", logValuer{}),
	)
	got := lastJSONLine(t, &buf)

	// 键与值的编码都是 zerolog 的惯例：message / 小写 level，duration 毫秒整数，
	// []byte 是 JSON 字符串，组展平成点号键。
	want := map[string]any{
		"level":   "info",
		"message": "hello",
		"s":       "v",
		"i":       float64(-3),
		"u":       float64(7),
		"b":       true,
		"f":       1.5,
		"d":       float64(1500),
		"t":       "2026-12-27T19:00:00Z",
		"err":     "boom",
		"raw":     "hi",
		"g.k":     "v",
		"g.n":     float64(1),
		"obj":     map[string]any{"a": float64(1)},
		"lv":      "resolved",
	}
	for k, v := range want {
		if !reflect.DeepEqual(got[k], v) {
			t.Errorf("field %q = %#v, want %#v", k, got[k], v)
		}
	}
	// 记录时间按 zerolog 的 TimeFieldFormat（默认 RFC3339，秒级）输出。
	if s, ok := got["time"].(string); !ok {
		t.Errorf("time = %#v, want RFC3339 string", got["time"])
	} else if _, err := time.Parse(time.RFC3339, s); err != nil {
		t.Errorf("time = %q, not RFC3339: %v", s, err)
	}
	for _, k := range []string{"caller", "stacktrace", "function"} {
		if _, ok := got[k]; ok {
			t.Errorf("unexpected field %q in %q", k, buf.String())
		}
	}
}

func TestLevelMapping(t *testing.T) {
	// 门槛放到 Debug 以下（拿 LevelDebug-4 当 trace 用）：低于 Debug 的 slog 级别记为 trace；
	// Error 及以上一律是 error，永不映射到会 os.Exit 的 fatal 或会 panic 的 panic（slog 没有这两种语义）。
	tests := []struct {
		level slog.Level
		want  string
	}{
		{slog.LevelDebug - 8, "trace"},
		{slog.LevelDebug - 4, "trace"},
		{slog.LevelDebug - 1, "trace"},
		{slog.LevelDebug, "debug"},
		{slog.LevelInfo, "info"},
		{slog.LevelWarn, "warn"},
		{slog.LevelWarn + 1, "warn"},
		{slog.LevelError, "error"},
		{slog.LevelError + 4, "error"},
		{slog.LevelError + 100, "error"},
	}
	trace := new(slog.LevelVar)
	trace.Set(slog.LevelDebug - 8)
	var buf bytes.Buffer
	logger := newLogger(t, ignitizerolog.JSON, ignitilog.Config{LevelVar: trace}, &buf)
	for _, tt := range tests {
		if !logger.Enabled(context.Background(), tt.level) {
			t.Errorf("Enabled(%s) = false at trace threshold", tt.level)
			continue
		}
		buf.Reset()
		logger.Log(context.Background(), tt.level, "m")
		if got := lastJSONLine(t, &buf)["level"]; got != tt.want {
			t.Errorf("slog level %s written as %v, want %q", tt.level, got, tt.want)
		}
	}
}

func TestConsoleLine(t *testing.T) {
	var buf bytes.Buffer
	logger := newLogger(t, ignitizerolog.Console, ignitilog.Config{}, &buf)
	logger.Warn("watch-out", "count", 3, "took", 1500*time.Millisecond)

	line := strings.TrimSuffix(buf.String(), "\n")
	// 时间（RFC3339）+ 三字母级别 + 消息 + key=value（字段按键名排序）；无 ANSI 颜色。
	parts := strings.Split(line, " ")
	if len(parts) != 5 {
		t.Fatalf("console line %q split into %d space-separated parts, want 5", line, len(parts))
	}
	if _, err := time.Parse(time.RFC3339, parts[0]); err != nil {
		t.Errorf("console time %q is not RFC3339: %v", parts[0], err)
	}
	if parts[1] != "WRN" || parts[2] != "watch-out" {
		t.Errorf("console line = %q, want <time> WRN watch-out …", line)
	}
	if fields := strings.Join(parts[3:], " "); fields != "count=3 took=1500" {
		t.Errorf("console fields = %q, want %q", fields, "count=3 took=1500")
	}
	if strings.ContainsRune(line, '\x1b') {
		t.Errorf("console line contains ANSI escape: %q", line)
	}
}

func TestLevelVarDrivesLevel(t *testing.T) {
	for _, b := range builders {
		t.Run(b.name, func(t *testing.T) {
			lv := new(slog.LevelVar)
			var buf bytes.Buffer
			logger := newLogger(t, b.build, ignitilog.Config{LevelVar: lv}, &buf)

			lv.Set(slog.LevelWarn)
			logger.Info("dropped")
			if buf.Len() != 0 {
				t.Fatalf("info record written at warn level: %q", buf.String())
			}
			logger.Warn("kept")
			if buf.Len() == 0 {
				t.Fatal("warn record dropped at warn level")
			}

			// 运行时改级别即时生效，不需要重建 handler（contrib/builtin/debug 的 /loglevel 走这条路）。
			lv.Set(slog.LevelError)
			if logger.Enabled(context.Background(), slog.LevelWarn) {
				t.Error("Enabled(Warn) = true after LevelVar.Set(Error)")
			}
			lv.Set(slog.LevelDebug)
			if !logger.Enabled(context.Background(), slog.LevelDebug) {
				t.Error("Enabled(Debug) = false after LevelVar.Set(Debug)")
			}

			// Level 非空时写入调用方提供的 LevelVar，归一化规则同 StdlibJSON。
			if _, _, err := ignitilog.NewHandler(b.build, ignitilog.Config{Level: "debug", LevelVar: lv, Writer: io.Discard}); err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			if got := lv.Level(); got != slog.LevelDebug {
				t.Errorf("LevelVar = %v, want debug", got)
			}
		})
	}
}

func TestEnabledMapping(t *testing.T) {
	tests := []struct {
		at    slog.Level
		level slog.Level
		want  bool
	}{
		// 与标准库 handler 同语义：低于门槛的记录一律不记，哪怕它只比 Debug 低一点。
		{slog.LevelDebug, slog.LevelDebug - 4, false},
		{slog.LevelDebug, slog.LevelDebug - 1, false},
		{slog.LevelDebug - 4, slog.LevelDebug - 4, true},
		{slog.LevelDebug - 4, slog.LevelDebug, true},
		{slog.LevelInfo, slog.LevelDebug, false},
		{slog.LevelInfo, slog.LevelInfo - 1, false},
		{slog.LevelInfo, slog.LevelInfo, true},
		{slog.LevelWarn, slog.LevelInfo, false},
		{slog.LevelWarn, slog.LevelWarn, true},
		{slog.LevelWarn, slog.LevelWarn + 1, true},
		{slog.LevelError, slog.LevelWarn, false},
		{slog.LevelError, slog.LevelError, true},
		{slog.LevelError, slog.LevelError + 100, true},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("at=%s level=%s", tt.at, tt.level), func(t *testing.T) {
			lv := new(slog.LevelVar)
			lv.Set(tt.at)
			root, _, err := ignitilog.NewHandler(ignitizerolog.JSON, ignitilog.Config{LevelVar: lv, Writer: io.Discard})
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			// 派生的 handler 共用同一个级别门。
			for name, h := range map[string]slog.Handler{
				"root":      root,
				"withAttrs": root.WithAttrs([]slog.Attr{slog.String("a", "1")}),
				"withGroup": root.WithGroup("g"),
			} {
				if got := h.Enabled(context.Background(), tt.level); got != tt.want {
					t.Errorf("%s.Enabled(%s) = %v, want %v", name, tt.level, got, tt.want)
				}
			}
		})
	}
}

func TestGlobalLevelStillApplies(t *testing.T) {
	// zerolog 的事件构造绕不开它的全局级别；本包不读不写，但它变了这里照常生效。
	prev := rszerolog.GlobalLevel()
	t.Cleanup(func() { rszerolog.SetGlobalLevel(prev) })

	var buf bytes.Buffer
	logger := newLogger(t, ignitizerolog.JSON, ignitilog.Config{}, &buf)
	rszerolog.SetGlobalLevel(rszerolog.Disabled)
	if logger.Enabled(context.Background(), slog.LevelError) {
		t.Error("Enabled(Error) = true under zerolog.SetGlobalLevel(Disabled)")
	}
	logger.Error("dropped")
	if buf.Len() != 0 {
		t.Errorf("record written under zerolog.SetGlobalLevel(Disabled): %q", buf.String())
	}
	rszerolog.SetGlobalLevel(rszerolog.TraceLevel)
	logger.Error("kept")
	if buf.Len() == 0 {
		t.Error("record dropped after restoring zerolog global level")
	}
}

func TestAddSource(t *testing.T) {
	// AddSource 用 zerolog 自己的 CallerMarshalFunc 渲染记录的调用点：文件全路径:行号。
	for _, b := range builders {
		t.Run(b.name, func(t *testing.T) {
			var with, without bytes.Buffer
			h, _, err := ignitilog.NewHandler(b.build, ignitilog.Config{AddSource: true, Writer: &with})
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			_, file, line, _ := runtime.Caller(0) // 下一行是日志调用点
			slog.New(h).Info("here")

			h, _, err = ignitilog.NewHandler(b.build, ignitilog.Config{Writer: &without})
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			slog.New(h).Info("here")

			// JSON 输出 zerolog 惯例的完整路径；ConsoleWriter 自己把路径裁成文件名。
			want := filepath.Base(file) + ":" + strconv.Itoa(line+1)
			if !strings.Contains(with.String(), want) {
				t.Errorf("AddSource output %q does not contain caller %q", with.String(), want)
			}
			if b.name == "json" && !strings.Contains(with.String(), file+":"+strconv.Itoa(line+1)) {
				t.Errorf("JSON AddSource output %q does not contain full caller path %q", with.String(), file)
			}
			if strings.Contains(without.String(), "zerolog_test.go") {
				t.Errorf("output without AddSource carries caller: %q", without.String())
			}
		})
	}
}

func TestAddSourceStaysTopLevelUnderGroup(t *testing.T) {
	var buf bytes.Buffer
	h, _, err := ignitilog.NewHandler(ignitizerolog.JSON, ignitilog.Config{AddSource: true, Writer: &buf})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	slog.New(h.WithGroup("g")).Info("here")
	got := lastJSONLine(t, &buf)
	if _, ok := got["caller"]; !ok {
		t.Errorf("caller moved into group: %v", got)
	}
	if _, ok := got["g.caller"]; ok {
		t.Errorf("caller nested under group: %v", got)
	}
}

// 组语义遵守 slog 契约：WithGroup 之前 WithAttrs 的属性留在外层，之后的属性与记录自带的
// 属性落在组内；全部展平成点号键（zerolog 惯例）。
func TestWithAttrsAndGroup(t *testing.T) {
	var buf bytes.Buffer
	root, _, err := ignitilog.NewHandler(ignitizerolog.JSON, ignitilog.Config{Writer: &buf})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}

	// WithAttrs 在 WithGroup 之前：属性留在顶层（上游 SlogHandler 会错放进组里）。
	slog.New(root.WithAttrs([]slog.Attr{slog.String("a", "1")}).WithGroup("g")).Info("msg", slog.String("k", "v"))
	if got := lastJSONLine(t, &buf); got["a"] != "1" || got["g.k"] != "v" {
		t.Errorf("WithAttrs before WithGroup: %v, want a=1 and g.k=v", got)
	} else if _, ok := got["g.a"]; ok {
		t.Errorf("WithAttrs before WithGroup nested into group: %v", got)
	}

	// 多层组：每层的属性落在自己那一层，记录属性落在最内层。
	buf.Reset()
	deep := root.WithGroup("a").WithAttrs([]slog.Attr{slog.String("x", "1")}).WithGroup("b").WithAttrs([]slog.Attr{slog.String("y", "2")})
	slog.New(deep).Info("msg", slog.String("k", "v"))
	got := lastJSONLine(t, &buf)
	want := map[string]any{"level": "info", "message": "msg", "a.x": "1", "a.b.y": "2", "a.b.k": "v"}
	for k, v := range want {
		if !reflect.DeepEqual(got[k], v) {
			t.Errorf("field %q = %#v, want %#v (record: %v)", k, got[k], v, got)
		}
	}

	// 父 handler 不受子 handler 的 WithAttrs 影响。
	buf.Reset()
	slog.New(root).Info("msg")
	if got := lastJSONLine(t, &buf); len(got) != 3 {
		t.Errorf("root handler picked up child attrs: %v", got)
	}

	// 没有任何属性的组整层省略；空组名返回原 handler。
	buf.Reset()
	slog.New(root.WithGroup("empty").WithGroup("nested")).Info("msg")
	if got := lastJSONLine(t, &buf); len(got) != 3 {
		t.Errorf("empty groups should be omitted: %v", got)
	}
	if !reflect.DeepEqual(root.WithGroup(""), root) {
		t.Error(`WithGroup("") did not return the receiver`)
	}

	// 记录里的内联组与嵌套组照常展平。
	buf.Reset()
	slog.New(root).Info("nested", slog.Group("in", slog.Group("deep", slog.String("x", "1"))), slog.Group("", slog.String("top", "1")))
	if got := lastJSONLine(t, &buf); got["in.deep.x"] != "1" || got["top"] != "1" {
		t.Errorf("inline/nested groups = %v, want in.deep.x=1 and top=1", got)
	}
}

func TestFlushableFromWriter(t *testing.T) {
	for _, b := range builders {
		t.Run(b.name, func(t *testing.T) {
			w := &flushWriter{}
			_, flush, err := ignitilog.NewHandler(b.build, ignitilog.Config{Writer: w})
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			if err := flush.Flush(); err != nil || w.flushes != 1 {
				t.Errorf("Flush() = %v after %d writer flushes, want nil after 1", err, w.flushes)
			}

			// 不支持刷出的 Writer 退化为 no-op，Flushable 恒非 nil。
			_, flush, err = ignitilog.NewHandler(b.build, ignitilog.Config{Writer: &bytes.Buffer{}})
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			if flush == nil {
				t.Fatal("Flushable = nil for plain writer")
			}
			if err := flush.Flush(); err != nil {
				t.Errorf("Flush() on plain writer = %v, want nil", err)
			}
		})
	}
}

func TestStandaloneCall(t *testing.T) {
	for _, b := range builders {
		t.Run(b.name, func(t *testing.T) {
			// 直接调用也走归一化：Level 非法报错（不会静默回退到 info）。
			if _, err := b.build(ignitilog.Config{Level: "nope", Writer: io.Discard}); err == nil || !strings.Contains(err.Error(), "unrecognized level") {
				t.Errorf("build(Level: nope) error = %v, want unrecognized level", err)
			}

			var buf bytes.Buffer
			h, err := b.build(ignitilog.Config{Writer: &buf})
			if err != nil {
				t.Fatalf("build() error = %v", err)
			}
			if h == nil {
				t.Fatal("build() handler = nil")
			}
			logger := slog.New(h)
			logger.Debug("dropped") // 未指定级别：默认 info
			if buf.Len() != 0 {
				t.Errorf("debug record written at default level: %q", buf.String())
			}
			logger.Info("kept")
			if buf.Len() == 0 {
				t.Error("info record dropped at default level")
			}

			// Writer 为 nil 默认 os.Stderr：只验证能构造，不往 stderr 写。
			if h, err := b.build(ignitilog.Config{}); err != nil || h == nil {
				t.Errorf("build(Config{}) = (%v, %v), want non-nil handler", h, err)
			}
		})
	}
}

func TestConcurrentWrites(t *testing.T) {
	// bytes.Buffer 不是并发安全的：Config.Writer 只承诺是 io.Writer，串行化是 handler 的责任
	// （zerolog 自己不做）。
	for _, b := range builders {
		t.Run(b.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := newLogger(t, b.build, ignitilog.Config{}, &buf)

			const goroutines, perGoroutine = 32, 50
			var wg sync.WaitGroup
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					for i := 0; i < perGoroutine; i++ {
						logger.Info("concurrent", "g", g, "i", i)
					}
				}(g)
			}
			wg.Wait()

			if got, want := strings.Count(buf.String(), "\n"), goroutines*perGoroutine; got != want {
				t.Errorf("wrote %d lines, want %d (interleaved writes would merge or split lines)", got, want)
			}
			for _, line := range strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n") {
				if !strings.Contains(line, "concurrent") {
					t.Errorf("corrupted line %q", line)
				}
			}
		})
	}
}
