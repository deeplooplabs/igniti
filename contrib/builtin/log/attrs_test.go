package log_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"

	ignitilog "github.com/deeplooplabs/igniti/contrib/builtin/log"
)

func attrsEqual(a, b []slog.Attr) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Equal(b[i]) {
			return false
		}
	}
	return true
}

type attrsBatch struct {
	attrs       []slog.Attr
	wantSameCtx bool
}

func TestWithAttrs(t *testing.T) {
	s := func(k, v string) slog.Attr { return slog.String(k, v) }
	tests := []struct {
		name    string
		batches []attrsBatch
		want    []slog.Attr
	}{
		{
			name:    "empty attrs leaves context unchanged",
			batches: []attrsBatch{{attrs: nil, wantSameCtx: true}},
			want:    nil,
		},
		{
			name:    "single batch preserves order",
			batches: []attrsBatch{{attrs: []slog.Attr{s("request_id", "rid-1"), slog.Int("n", 7)}}},
			want:    []slog.Attr{s("request_id", "rid-1"), slog.Int("n", 7)},
		},
		{
			name: "later call overrides same key and keeps untouched order",
			batches: []attrsBatch{
				{attrs: []slog.Attr{s("request_id", "rid-1"), s("user_id", "u1")}},
				{attrs: []slog.Attr{s("user_id", "u2"), s("lang", "zh")}},
			},
			want: []slog.Attr{s("request_id", "rid-1"), s("user_id", "u2"), s("lang", "zh")},
		},
		{
			name: "duplicate keys within batch keep last value",
			batches: []attrsBatch{{
				attrs: []slog.Attr{s("k", "first"), s("j", "keep"), s("k", "last")},
			}},
			want: []slog.Attr{s("j", "keep"), s("k", "last")},
		},
		{
			name: "override does not reorder untouched keys",
			batches: []attrsBatch{
				{attrs: []slog.Attr{s("a", "1"), s("b", "2"), s("c", "3")}},
				{attrs: []slog.Attr{s("b", "20"), s("d", "4")}},
			},
			want: []slog.Attr{s("a", "1"), s("c", "3"), s("b", "20"), s("d", "4")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			for _, batch := range tt.batches {
				prev := ctx
				ctx = ignitilog.WithAttrs(ctx, batch.attrs...)
				if batch.wantSameCtx && ctx != prev {
					t.Error("WithAttrs() with no attrs should return the same context")
				}
			}
			got := ignitilog.AttrsFrom(ctx)
			if !attrsEqual(got, tt.want) {
				t.Errorf("AttrsFrom() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestAttrsFromIsolationAndCopy(t *testing.T) {
	if got := ignitilog.AttrsFrom(context.Background()); got != nil {
		t.Fatalf("AttrsFrom(background) = %v, want nil", got)
	}

	parent := ignitilog.WithAttrs(context.Background(), slog.String("a", "1"))
	child := ignitilog.WithAttrs(parent, slog.String("b", "2"))

	if got := ignitilog.AttrsFrom(parent); !attrsEqual(got, []slog.Attr{slog.String("a", "1")}) {
		t.Errorf("parent attrs mutated by child: %v", got)
	}
	if got := ignitilog.AttrsFrom(child); !attrsEqual(got, []slog.Attr{
		slog.String("a", "1"),
		slog.String("b", "2"),
	}) {
		t.Errorf("child attrs = %v", got)
	}

	view := ignitilog.AttrsFrom(parent)
	view[0] = slog.String("a", "mutated")
	if got := ignitilog.AttrsFrom(parent); !attrsEqual(got, []slog.Attr{slog.String("a", "1")}) {
		t.Errorf("AttrsFrom() result mutation leaked into context: %v", got)
	}
}

func TestNewAttrsHandlerNil(t *testing.T) {
	if h := ignitilog.NewAttrsHandler(nil); h != nil {
		t.Fatalf("NewAttrsHandler(nil) = %v, want nil", h)
	}
}

func TestNewAttrsHandler(t *testing.T) {
	tests := []struct {
		name  string
		build func(buf *bytes.Buffer) slog.Handler
		ctx   func() context.Context
		log   func(l *slog.Logger, ctx context.Context)
		check func(t *testing.T, m map[string]any, out string)
	}{
		{
			name: "injects request attrs from context",
			build: func(buf *bytes.Buffer) slog.Handler {
				return ignitilog.NewAttrsHandler(slog.NewJSONHandler(buf, nil))
			},
			ctx: func() context.Context {
				return ignitilog.WithAttrs(context.Background(),
					slog.String("request_id", "rid-1"),
					slog.String("user_id", "u1"),
				)
			},
			log: func(l *slog.Logger, ctx context.Context) { l.InfoContext(ctx, "hello") },
			check: func(t *testing.T, m map[string]any, _ string) {
				if m["msg"] != "hello" || m["level"] != "INFO" {
					t.Errorf("record = %v", m)
				}
				if m["request_id"] != "rid-1" || m["user_id"] != "u1" {
					t.Errorf("injected attrs missing: %v", m)
				}
			},
		},
		{
			name: "no context attrs passes through",
			build: func(buf *bytes.Buffer) slog.Handler {
				return ignitilog.NewAttrsHandler(slog.NewJSONHandler(buf, nil))
			},
			ctx: context.Background,
			log: func(l *slog.Logger, ctx context.Context) { l.InfoContext(ctx, "hello") },
			check: func(t *testing.T, m map[string]any, out string) {
				if m["msg"] != "hello" {
					t.Errorf("record = %v", m)
				}
				if _, ok := m["request_id"]; ok {
					t.Errorf("unexpected request_id in %q", out)
				}
			},
		},
		{
			name: "duplicate key in batch emits once with later value",
			build: func(buf *bytes.Buffer) slog.Handler {
				return ignitilog.NewAttrsHandler(slog.NewJSONHandler(buf, nil))
			},
			ctx: func() context.Context {
				return ignitilog.WithAttrs(context.Background(),
					slog.String("request_id", "old"),
					slog.String("request_id", "new"),
				)
			},
			log: func(l *slog.Logger, ctx context.Context) { l.InfoContext(ctx, "hello") },
			check: func(t *testing.T, m map[string]any, out string) {
				if n := strings.Count(out, `"request_id":`); n != 1 {
					t.Errorf("request_id appears %d times in %q, want 1", n, out)
				}
				if m["request_id"] != "new" {
					t.Errorf("request_id = %v, want new", m["request_id"])
				}
			},
		},
		{
			name: "WithAttrs on decorated handler preserves injection",
			build: func(buf *bytes.Buffer) slog.Handler {
				return ignitilog.NewAttrsHandler(slog.NewJSONHandler(buf, nil)).
					WithAttrs([]slog.Attr{slog.String("component", "api")})
			},
			ctx: func() context.Context {
				return ignitilog.WithAttrs(context.Background(), slog.String("request_id", "rid-1"))
			},
			log: func(l *slog.Logger, ctx context.Context) { l.InfoContext(ctx, "hello") },
			check: func(t *testing.T, m map[string]any, _ string) {
				if m["component"] != "api" {
					t.Errorf("handler attrs lost: %v", m)
				}
				if m["request_id"] != "rid-1" {
					t.Errorf("context attrs lost after WithAttrs: %v", m)
				}
			},
		},
		{
			name: "WithGroup nests injected attrs in current group",
			build: func(buf *bytes.Buffer) slog.Handler {
				return ignitilog.NewAttrsHandler(slog.NewJSONHandler(buf, nil)).WithGroup("req")
			},
			ctx: func() context.Context {
				return ignitilog.WithAttrs(context.Background(), slog.String("request_id", "rid-1"))
			},
			log: func(l *slog.Logger, ctx context.Context) { l.InfoContext(ctx, "hello") },
			check: func(t *testing.T, m map[string]any, _ string) {
				if m["msg"] != "hello" {
					t.Errorf("msg = %v, want hello", m["msg"])
				}
				group, ok := m["req"].(map[string]any)
				if !ok {
					t.Fatalf("group req missing: %v", m)
				}
				if group["request_id"] != "rid-1" {
					t.Errorf("request_id not inside group: %v", m)
				}
				if _, ok := m["request_id"]; ok {
					t.Errorf("request_id leaked to top level: %v", m)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			h := tt.build(&buf)
			logger := slog.New(h)
			ctx := tt.ctx()
			tt.log(logger, ctx)
			out := buf.String()
			m := parseJSONLine(t, out)
			tt.check(t, m, out)
		})
	}
}

func TestNewAttrsHandlerEnabledDelegates(t *testing.T) {
	tests := []struct {
		name      string
		baseLevel slog.Level
		wantInfo  bool
		wantWarn  bool
		wantDebug bool
	}{
		{"debug allows all", slog.LevelDebug, true, true, true},
		{"info filters debug", slog.LevelInfo, true, true, false},
		{"warn filters info", slog.LevelWarn, false, true, false},
		{"error filters warn", slog.LevelError, false, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := slog.NewJSONHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: tt.baseLevel})
			h := ignitilog.NewAttrsHandler(base)
			ctx := context.Background()
			if got := h.Enabled(ctx, slog.LevelInfo); got != tt.wantInfo {
				t.Errorf("Enabled(INFO) = %v, want %v", got, tt.wantInfo)
			}
			if got := h.Enabled(ctx, slog.LevelWarn); got != tt.wantWarn {
				t.Errorf("Enabled(WARN) = %v, want %v", got, tt.wantWarn)
			}
			if got := h.Enabled(ctx, slog.LevelDebug); got != tt.wantDebug {
				t.Errorf("Enabled(DEBUG) = %v, want %v", got, tt.wantDebug)
			}
		})
	}
}

func TestNewHandlerWithAttrsHandlerExplicitComposition(t *testing.T) {
	for _, b := range stdlibBuilders {
		t.Run(b.name, func(t *testing.T) {
			var buf bytes.Buffer
			h, flush, err := ignitilog.NewHandler(b.build, ignitilog.Config{Level: "info", Writer: &buf})
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			if flush == nil {
				t.Fatal("Flushable = nil")
			}
			logger := slog.New(ignitilog.NewAttrsHandler(h))
			ctx := ignitilog.WithAttrs(context.Background(), slog.String("request_id", "rid-9"))
			logger.InfoContext(ctx, "hello", "k", 7)
			out := buf.String()

			if strings.Count(out, "rid-9") != 1 {
				t.Errorf("request_id should appear exactly once (no double injection): %q", out)
			}
			for _, want := range []string{"hello"} {
				if !strings.Contains(out, want) {
					t.Errorf("output %q missing %q", out, want)
				}
			}
			if b.isJSON {
				m := parseJSONLine(t, out)
				if m["request_id"] != "rid-9" || m["k"] != float64(7) {
					t.Errorf("json record = %v", m)
				}
			} else {
				for _, want := range []string{"request_id=rid-9", "k=7"} {
					if !strings.Contains(out, want) {
						t.Errorf("text output %q missing %q", out, want)
					}
				}
			}
		})
	}
}

func TestAttrsHandlerConcurrent(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(ignitilog.NewAttrsHandler(slog.NewJSONHandler(&buf, nil)))

	const goroutines = 8
	const perGoroutine = 25
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := ignitilog.WithAttrs(context.Background(), slog.Int("worker", g))
			for i := 0; i < perGoroutine; i++ {
				logger.InfoContext(ctx, "work", "i", i)
			}
		}()
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != goroutines*perGoroutine {
		t.Fatalf("got %d log lines, want %d", len(lines), goroutines*perGoroutine)
	}
	for _, line := range lines {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("parse json line %q: %v", line, err)
		}
		if _, ok := m["worker"]; !ok {
			t.Errorf("line missing worker attr: %s", line)
		}
		if m["msg"] != "work" {
			t.Errorf("unexpected msg in line: %s", line)
		}
	}
}
