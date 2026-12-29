package zap_test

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

	ignitilog "github.com/deeplooplabs/igniti/contrib/builtin/log"
	ignitizap "github.com/deeplooplabs/igniti/contrib/log-zap"
)

var builders = []struct {
	name  string
	build func(ignitilog.Config) (slog.Handler, error)
}{
	{"json", ignitizap.JSON},
	{"console", ignitizap.Console},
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
	logger := newLogger(t, ignitizap.JSON, ignitilog.Config{Level: "info"}, &buf)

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

	// 键跟 zap 生产预设；值的编码跟 StdlibJSON（duration 纳秒整数、time RFC3339Nano）。
	want := map[string]any{
		"level": "info",
		"msg":   "hello",
		"s":     "v",
		"i":     float64(-3),
		"u":     float64(7),
		"b":     true,
		"f":     1.5,
		"d":     float64(1500000000),
		"t":     "2026-12-27T19:00:00.123456789Z",
		"err":   "boom",
		"raw":   "aGk=",
		"g":     map[string]any{"k": "v", "n": float64(1)},
		"obj":   map[string]any{"a": float64(1)},
		"lv":    "resolved",
	}
	for k, v := range want {
		if !reflect.DeepEqual(got[k], v) {
			t.Errorf("field %q = %#v, want %#v", k, got[k], v)
		}
	}
	// ts 是 RFC3339Nano 字符串（生产预设的 epoch 浮点改成了与 StdlibJSON 一致）。
	if s, ok := got["ts"].(string); !ok {
		t.Errorf("ts = %#v, want RFC3339Nano string", got["ts"])
	} else if _, err := time.Parse(time.RFC3339Nano, s); err != nil {
		t.Errorf("ts = %q, not RFC3339Nano: %v", s, err)
	}
	// 没有请求的东西不输出：caller 只在 AddSource 时有，堆栈永远没有（见 TestErrorHasNoStacktrace）。
	for _, k := range []string{"caller", "logger", "function", "stacktrace"} {
		if _, ok := got[k]; ok {
			t.Errorf("unexpected field %q in %q", k, buf.String())
		}
	}
}

func TestErrorHasNoStacktrace(t *testing.T) {
	// zapslog 默认给 Error 及以上记录附带堆栈；slog 没有堆栈语义，这里关掉。
	var buf bytes.Buffer
	logger := newLogger(t, ignitizap.JSON, ignitilog.Config{}, &buf)
	logger.Error("failed", "err", errors.New("boom"))
	if got := lastJSONLine(t, &buf); got["level"] != "error" || got["err"] != "boom" {
		t.Errorf("record = %v, want level=error err=boom", got)
	} else if _, ok := got["stacktrace"]; ok {
		t.Errorf("error record carries stacktrace: %q", buf.String())
	}
	if strings.Count(buf.String(), "\n") != 1 {
		t.Errorf("error record is not a single line: %q", buf.String())
	}
}

// 同一组属性喂给 StdlibJSON 与 zap.JSON：去掉信封键后两边必须逐字节一致，
// 这样换后端只改字段名，不改任何值的类型或单位（duration 纳秒、time RFC3339Nano、
// error 取文本、[]byte base64、组嵌套、空键组内联、空 Attr 丢弃）。
func TestValueEncodingMatchesStdlib(t *testing.T) {
	ts := time.Date(2026, 12, 27, 19, 0, 0, 123456789, time.UTC)
	attrs := []slog.Attr{
		slog.Duration("d", 1500*time.Millisecond),
		slog.Time("t", ts),
		slog.Time("tz", time.Date(2026, 12, 27, 19, 0, 0, 120000000, time.UTC)), // 尾零时间：RFC3339Nano 裁成 .12Z，两边必须一致
		slog.Any("pt", &ts),
		slog.Uint64("big", 1<<63),
		slog.Group("g", slog.Int("n", 1)),
		slog.Group("", slog.Group("in", slog.String("x", "1"))),
		slog.Group("empty"),
		slog.Any("err", fmt.Errorf("ctx: %w", errors.New("inner"))),
		slog.Any("nil", error(nil)),
		slog.Any("raw", []byte("hi")),
		slog.Any("lv", logValuer{}),
		slog.Attr{},
	}
	envelope := map[string]bool{"time": true, "level": true, "msg": true, "ts": true}

	var outputs []map[string]any
	for _, build := range []func(ignitilog.Config) (slog.Handler, error){ignitilog.StdlibJSON, ignitizap.JSON} {
		var buf bytes.Buffer
		logger := newLogger(t, build, ignitilog.Config{}, &buf)
		logger.LogAttrs(context.Background(), slog.LevelWarn, "cmp", attrs...)
		m := lastJSONLine(t, &buf)
		for k := range envelope {
			delete(m, k)
		}
		outputs = append(outputs, m)
	}
	if !reflect.DeepEqual(outputs[0], outputs[1]) {
		t.Errorf("attr encoding differs from StdlibJSON:\n stdlib: %v\n zap:    %v", outputs[0], outputs[1])
	}
}

func TestConsoleLine(t *testing.T) {
	// 时间用固定值：RFC3339Nano 保留纳秒精度但裁掉小数尾零，拿真实时钟断言固定位数并不可靠——
	// Windows 时钟是 100ns 分辨率，纳秒末两位恒为 00，输出永远不足 9 位。
	tests := []struct {
		nanos int
		want  string
	}{
		{123456789, "2026-12-27T19:00:00.123456789Z"},
		{120000000, "2026-12-27T19:00:00.12Z"}, // 尾零裁掉，与 StdlibJSON 同一编码
	}
	for _, tt := range tests {
		checkConsoleLine(t, tt.nanos, tt.want)
	}
}

// checkConsoleLine 以固定的记录时间（2026-12-27T19:00:00 + nanos）写一条 console 记录并核对整行。
func checkConsoleLine(t *testing.T, nanos int, want string) {
	t.Helper()
	var buf bytes.Buffer
	h, _, err := ignitilog.NewHandler(ignitizap.Console, ignitilog.Config{Writer: &buf})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	r := slog.NewRecord(time.Date(2026, 12, 27, 19, 0, 0, nanos, time.UTC), slog.LevelWarn, "watch out", 0)
	r.AddAttrs(slog.Int("count", 3), slog.Duration("took", 1500*time.Millisecond))
	if err := h.Handle(context.Background(), r); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}

	parts := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\t")
	// 字段键跟 zap 开发预设：T（时间）\t L（大写级别）\t M（消息）\t 字段以 JSON 对象附在行尾。
	if len(parts) != 4 {
		t.Fatalf("console line %q split into %d tab-separated parts, want 4", buf.String(), len(parts))
	}
	if parts[0] != want {
		t.Errorf("console time = %q, want %q (RFC3339Nano: nanosecond precision, trailing zeros trimmed)", parts[0], want)
	}
	if parts[1] != "WARN" || parts[2] != "watch out" {
		t.Errorf("console line = %q, want time\\tWARN\\twatch out\\t…", buf.String())
	}
	var fields map[string]any
	if err := json.Unmarshal([]byte(parts[3]), &fields); err != nil {
		t.Fatalf("console fields %q are not a JSON object: %v", parts[3], err)
	}
	// duration 按开发预设写成正文字符串（与 StdlibText 一致）。
	if want := map[string]any{"count": float64(3), "took": "1.5s"}; !reflect.DeepEqual(fields, want) {
		t.Errorf("console fields = %v, want %v", fields, want)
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
	// 门槛放到 Debug 以下时，更低的自定义级别（如拿 LevelDebug-4 当 trace 用）以 debug 写出。
	var buf bytes.Buffer
	trace := new(slog.LevelVar)
	trace.Set(slog.LevelDebug - 4)
	logger := newLogger(t, ignitizap.JSON, ignitilog.Config{LevelVar: trace}, &buf)
	logger.Log(context.Background(), slog.LevelDebug-4, "trace")
	if got := lastJSONLine(t, &buf)["level"]; got != "debug" {
		t.Errorf("LevelDebug-4 written as %v, want debug (zap has no trace level)", got)
	}

	tests := []struct {
		at    slog.Level
		level slog.Level
		want  bool
	}{
		// 与标准库 handler 同语义：低于门槛的记录一律不记（zapslog 会把它折成 Debug 放行，由 gate 拦住）。
		{slog.LevelDebug, slog.LevelDebug - 4, false},
		{slog.LevelDebug - 4, slog.LevelDebug - 4, true}, // 门槛放到 trace：zap 没有 trace，以 debug 写出
		{slog.LevelDebug - 4, slog.LevelDebug, true},
		{slog.LevelInfo, slog.LevelDebug, false},
		{slog.LevelInfo, slog.LevelInfo - 1, false}, // 落在 Debug 与 Info 之间的级别按低一级算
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
			root, _, err := ignitilog.NewHandler(ignitizap.JSON, ignitilog.Config{LevelVar: lv, Writer: io.Discard})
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

func TestAddSource(t *testing.T) {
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

			// zap 的 ShortCallerEncoder：包目录/文件名:行号。
			if want := "log-zap/" + filepath.Base(file) + ":" + strconv.Itoa(line+1); !strings.Contains(with.String(), want) {
				t.Errorf("AddSource output %q does not contain %q", with.String(), want)
			}
			if strings.Contains(without.String(), "zap_test.go") {
				t.Errorf("output without AddSource carries caller: %q", without.String())
			}
		})
	}
}

func TestWithAttrsAndGroup(t *testing.T) {
	var buf bytes.Buffer
	h, _, err := ignitilog.NewHandler(ignitizap.JSON, ignitilog.Config{Writer: &buf})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}

	slog.New(h.WithAttrs([]slog.Attr{slog.String("a", "1")}).WithGroup("g")).Info("msg", slog.String("k", "v"))
	if got := lastJSONLine(t, &buf); got["a"] != "1" || !reflect.DeepEqual(got["g"], map[string]any{"k": "v"}) {
		t.Errorf("WithAttrs/WithGroup record = %v, want a=1 and g={k:v}", got)
	}

	buf.Reset()
	slog.New(h).Info("inline", slog.Group("", slog.String("x", "1")), slog.Attr{})
	if got := lastJSONLine(t, &buf); got["x"] != "1" || len(got) != 4 {
		t.Errorf("empty-key group should inline and empty Attr should vanish: %v", got)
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
	// bytes.Buffer 不是并发安全的：Config.Writer 只承诺是 io.Writer，串行化是 handler 的责任。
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
