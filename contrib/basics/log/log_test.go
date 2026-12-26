package log_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"

	ignitelog "github.com/deeplooplabs/ignite/contrib/basics/log"
)

func newLevelVar(level slog.Level) *slog.LevelVar {
	lv := new(slog.LevelVar)
	lv.Set(level)
	return lv
}

type flushWriter struct {
	bytes.Buffer
	flushErr error
	flushes  int
}

func (w *flushWriter) Flush() error {
	w.flushes++
	return w.flushErr
}

type syncWriter struct {
	bytes.Buffer
	syncErr error
	syncs   int
}

func (w *syncWriter) Sync() error {
	w.syncs++
	return w.syncErr
}

type voidFlushWriter struct {
	bytes.Buffer
	flushes int
}

func (w *voidFlushWriter) Flush() { w.flushes++ }

type flushHandler struct {
	slog.Handler
	flushErr error
	flushes  int
}

func (h *flushHandler) Flush() error {
	h.flushes++
	return h.flushErr
}

type flushableFunc func() error

func (f flushableFunc) Flush() error { return f() }

func TestParseLevel(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    slog.Level
		wantErr bool
	}{
		{"debug", "debug", slog.LevelDebug, false},
		{"debug uppercase", "DEBUG", slog.LevelDebug, false},
		{"info padded", "  info\t", slog.LevelInfo, false},
		{"warn", "warn", slog.LevelWarn, false},
		{"warning alias", "Warning", slog.LevelWarn, false},
		{"error", "error", slog.LevelError, false},
		{"empty", "", slog.LevelInfo, true},
		{"blank", "   ", slog.LevelInfo, true},
		{"unknown", "trace", slog.LevelInfo, true},
		{"numeric", "1", slog.LevelInfo, true},
		{"offset not supported", "info+1", slog.LevelInfo, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ignitelog.ParseLevel(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("ParseLevel(%q) err = nil, want error (got %v)", tt.in, got)
				}
				if !strings.HasPrefix(err.Error(), "log:") {
					t.Errorf("error %q should carry log: prefix", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseLevel(%q) unexpected error: %v", tt.in, err)
			}
			if got != tt.want {
				t.Errorf("ParseLevel(%q) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

func TestNewHandlerNormalizesConfig(t *testing.T) {
	customWriter := &bytes.Buffer{}
	providedDebug := newLevelVar(slog.LevelDebug)
	providedError := newLevelVar(slog.LevelError)

	tests := []struct {
		name          string
		cfg           ignitelog.Config
		wantLevel     slog.Level
		wantWriter    io.Writer
		wantAddSource bool
	}{
		{
			name:          "zero config defaults to info and stderr",
			cfg:           ignitelog.Config{},
			wantLevel:     slog.LevelInfo,
			wantWriter:    os.Stderr,
			wantAddSource: false,
		},
		{
			name:          "explicit writer preserved",
			cfg:           ignitelog.Config{Writer: customWriter},
			wantLevel:     slog.LevelInfo,
			wantWriter:    customWriter,
			wantAddSource: false,
		},
		{
			name:          "level creates level var",
			cfg:           ignitelog.Config{Level: "debug"},
			wantLevel:     slog.LevelDebug,
			wantWriter:    os.Stderr,
			wantAddSource: false,
		},
		{
			name:          "warning alias parsed",
			cfg:           ignitelog.Config{Level: "warning", Writer: customWriter},
			wantLevel:     slog.LevelWarn,
			wantWriter:    customWriter,
			wantAddSource: false,
		},
		{
			name:          "provided level var with empty level keeps current level",
			cfg:           ignitelog.Config{LevelVar: providedError, Writer: customWriter},
			wantLevel:     slog.LevelError,
			wantWriter:    customWriter,
			wantAddSource: false,
		},
		{
			name:          "level overrides provided level var as initial level",
			cfg:           ignitelog.Config{Level: "warn", LevelVar: providedDebug, Writer: customWriter},
			wantLevel:     slog.LevelWarn,
			wantWriter:    customWriter,
			wantAddSource: false,
		},
		{
			name:          "add source propagated",
			cfg:           ignitelog.Config{AddSource: true, Writer: customWriter},
			wantLevel:     slog.LevelInfo,
			wantWriter:    customWriter,
			wantAddSource: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotCfg ignitelog.Config
			var built slog.Handler
			build := func(cfg ignitelog.Config) (slog.Handler, error) {
				gotCfg = cfg
				built = slog.NewTextHandler(cfg.Writer, &slog.HandlerOptions{
					Level:     cfg.LevelVar,
					AddSource: cfg.AddSource,
				})
				return built, nil
			}

			h, flush, err := ignitelog.NewHandler(build, tt.cfg)
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			if h != built {
				t.Errorf("NewHandler() handler = %p, want builder result %p", h, built)
			}
			if flush == nil {
				t.Error("NewHandler() Flushable = nil, want non-nil")
			}
			if gotCfg.Writer != tt.wantWriter {
				t.Errorf("resolved Writer = %v, want %v", gotCfg.Writer, tt.wantWriter)
			}
			if gotCfg.Level != tt.cfg.Level {
				t.Errorf("resolved Level = %q, want preserved %q", gotCfg.Level, tt.cfg.Level)
			}
			if gotCfg.AddSource != tt.wantAddSource {
				t.Errorf("resolved AddSource = %v, want %v", gotCfg.AddSource, tt.wantAddSource)
			}
			if gotCfg.LevelVar == nil {
				t.Fatal("resolved LevelVar = nil, want non-nil")
			}
			if tt.cfg.LevelVar != nil && gotCfg.LevelVar != tt.cfg.LevelVar {
				t.Error("resolved LevelVar should reuse caller-provided pointer")
			}
			if got := gotCfg.LevelVar.Level(); got != tt.wantLevel {
				t.Errorf("resolved level = %v, want %v", got, tt.wantLevel)
			}
		})
	}
}

func TestNewHandlerErrors(t *testing.T) {
	buildErr := errors.New("backend unavailable")
	okHandler := slog.NewTextHandler(io.Discard, nil)

	tests := []struct {
		name            string
		build           func(ignitelog.Config) (slog.Handler, error)
		cfg             ignitelog.Config
		wantErrContains string
		wantErrIs       error
		wantBuildCalled bool
	}{
		{
			name:            "nil builder",
			build:           nil,
			cfg:             ignitelog.Config{},
			wantErrContains: "log: nil handler builder",
			wantBuildCalled: false,
		},
		{
			name: "invalid level skips builder",
			build: func(ignitelog.Config) (slog.Handler, error) {
				return okHandler, nil
			},
			cfg:             ignitelog.Config{Level: "verbose"},
			wantErrContains: "log: unrecognized level",
			wantBuildCalled: false,
		},
		{
			name: "builder error propagated",
			build: func(ignitelog.Config) (slog.Handler, error) {
				return nil, buildErr
			},
			cfg:             ignitelog.Config{Level: "info", Writer: io.Discard},
			wantErrContains: "log: build handler",
			wantErrIs:       buildErr,
			wantBuildCalled: true,
		},
		{
			name: "builder returns nil handler and nil error",
			build: func(ignitelog.Config) (slog.Handler, error) {
				return nil, nil
			},
			cfg:             ignitelog.Config{Level: "info", Writer: io.Discard},
			wantErrContains: "log: handler builder returned nil handler",
			wantBuildCalled: true,
		},
		{
			name: "builder returns handler and error",
			build: func(ignitelog.Config) (slog.Handler, error) {
				return okHandler, buildErr
			},
			cfg:             ignitelog.Config{Level: "info", Writer: io.Discard},
			wantErrContains: "log: build handler",
			wantErrIs:       buildErr,
			wantBuildCalled: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			called := false
			build := tt.build
			if build != nil {
				orig := build
				build = func(cfg ignitelog.Config) (slog.Handler, error) {
					called = true
					return orig(cfg)
				}
			}

			h, flush, err := ignitelog.NewHandler(build, tt.cfg)
			if err == nil {
				t.Fatal("NewHandler() error = nil, want error")
			}
			if !strings.Contains(err.Error(), tt.wantErrContains) {
				t.Errorf("error %q should contain %q", err, tt.wantErrContains)
			}
			if tt.wantErrIs != nil && !errors.Is(err, tt.wantErrIs) {
				t.Errorf("error %v should wrap %v", err, tt.wantErrIs)
			}
			if h != nil || flush != nil {
				t.Errorf("on error got handler=%v flushable=%v, want both nil", h, flush)
			}
			if called != tt.wantBuildCalled {
				t.Errorf("builder called = %v, want %v", called, tt.wantBuildCalled)
			}
		})
	}
}

func TestNewHandlerFlushable(t *testing.T) {
	boom := errors.New("flush failed")

	tests := []struct {
		name  string
		setup func() (ignitelog.Config, func(ignitelog.Config) (slog.Handler, error), func(t *testing.T, flush ignitelog.Flushable))
	}{
		{
			name: "plain writer uses no-op flush",
			setup: func() (ignitelog.Config, func(ignitelog.Config) (slog.Handler, error), func(t *testing.T, _ ignitelog.Flushable)) {
				buf := &bytes.Buffer{}
				return ignitelog.Config{Writer: buf}, ignitelog.StdlibJSON, func(t *testing.T, flush ignitelog.Flushable) {
					if err := flush.Flush(); err != nil {
						t.Errorf("Flush() = %v, want nil", err)
					}
				}
			},
		},
		{
			name: "writer flush error propagated",
			setup: func() (ignitelog.Config, func(ignitelog.Config) (slog.Handler, error), func(t *testing.T, _ ignitelog.Flushable)) {
				w := &flushWriter{flushErr: boom}
				return ignitelog.Config{Writer: w}, ignitelog.StdlibText, func(t *testing.T, flush ignitelog.Flushable) {
					if err := flush.Flush(); !errors.Is(err, boom) {
						t.Errorf("Flush() = %v, want %v", err, boom)
					}
					if w.flushes != 1 {
						t.Errorf("writer flushes = %d, want 1", w.flushes)
					}
				}
			},
		},
		{
			name: "writer flush success",
			setup: func() (ignitelog.Config, func(ignitelog.Config) (slog.Handler, error), func(t *testing.T, _ ignitelog.Flushable)) {
				w := &flushWriter{}
				return ignitelog.Config{Writer: w}, ignitelog.StdlibJSON, func(t *testing.T, flush ignitelog.Flushable) {
					if err := flush.Flush(); err != nil {
						t.Errorf("Flush() = %v, want nil", err)
					}
					if w.flushes != 1 {
						t.Errorf("writer flushes = %d, want 1", w.flushes)
					}
				}
			},
		},
		{
			name: "writer sync adapted",
			setup: func() (ignitelog.Config, func(ignitelog.Config) (slog.Handler, error), func(t *testing.T, _ ignitelog.Flushable)) {
				w := &syncWriter{syncErr: boom}
				return ignitelog.Config{Writer: w}, ignitelog.StdlibJSON, func(t *testing.T, flush ignitelog.Flushable) {
					if err := flush.Flush(); !errors.Is(err, boom) {
						t.Errorf("Flush() = %v, want %v", err, boom)
					}
					if w.syncs != 1 {
						t.Errorf("writer syncs = %d, want 1", w.syncs)
					}
				}
			},
		},
		{
			name: "writer sync success",
			setup: func() (ignitelog.Config, func(ignitelog.Config) (slog.Handler, error), func(t *testing.T, _ ignitelog.Flushable)) {
				w := &syncWriter{}
				return ignitelog.Config{Writer: w}, ignitelog.StdlibText, func(t *testing.T, flush ignitelog.Flushable) {
					if err := flush.Flush(); err != nil {
						t.Errorf("Flush() = %v, want nil", err)
					}
					if w.syncs != 1 {
						t.Errorf("writer syncs = %d, want 1", w.syncs)
					}
				}
			},
		},
		{
			name: "writer void flush adapted",
			setup: func() (ignitelog.Config, func(ignitelog.Config) (slog.Handler, error), func(t *testing.T, _ ignitelog.Flushable)) {
				w := &voidFlushWriter{}
				return ignitelog.Config{Writer: w}, ignitelog.StdlibJSON, func(t *testing.T, flush ignitelog.Flushable) {
					if err := flush.Flush(); err != nil {
						t.Errorf("Flush() = %v, want nil", err)
					}
					if w.flushes != 1 {
						t.Errorf("writer flushes = %d, want 1", w.flushes)
					}
				}
			},
		},
		{
			name: "handler flush preferred over writer",
			setup: func() (ignitelog.Config, func(ignitelog.Config) (slog.Handler, error), func(t *testing.T, _ ignitelog.Flushable)) {
				w := &flushWriter{}
				fh := &flushHandler{Handler: slog.NewTextHandler(w, nil), flushErr: boom}
				build := func(ignitelog.Config) (slog.Handler, error) { return fh, nil }
				return ignitelog.Config{Writer: w}, build, func(t *testing.T, flush ignitelog.Flushable) {
					if err := flush.Flush(); !errors.Is(err, boom) {
						t.Errorf("Flush() = %v, want %v", err, boom)
					}
					if fh.flushes != 1 {
						t.Errorf("handler flushes = %d, want 1", fh.flushes)
					}
					if w.flushes != 0 {
						t.Errorf("writer flushes = %d, want 0 when handler implements Flushable", w.flushes)
					}
				}
			},
		},
		{
			name: "default nil writer flushable is non-nil",
			setup: func() (ignitelog.Config, func(ignitelog.Config) (slog.Handler, error), func(t *testing.T, _ ignitelog.Flushable)) {
				return ignitelog.Config{}, ignitelog.StdlibJSON, func(t *testing.T, flush ignitelog.Flushable) {
					if flush == nil {
						t.Error("Flushable = nil, want non-nil")
					}
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, build, check := tt.setup()
			h, flush, err := ignitelog.NewHandler(build, cfg)
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			if h == nil {
				t.Fatal("NewHandler() handler = nil")
			}
			if flush == nil {
				t.Fatal("NewHandler() Flushable = nil")
			}
			check(t, flush)
		})
	}
}

var stdlibBuilders = []struct {
	name   string
	build  func(ignitelog.Config) (slog.Handler, error)
	isJSON bool
}{
	{"json", ignitelog.StdlibJSON, true},
	{"text", ignitelog.StdlibText, false},
}

func parseJSONLine(t *testing.T, out string) map[string]any {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) == 0 || lines[0] == "" {
		t.Fatalf("no log output: %q", out)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &m); err != nil {
		t.Fatalf("parse json log %q: %v", lines[len(lines)-1], err)
	}
	return m
}

func TestStdlibHandlers(t *testing.T) {
	for _, b := range stdlibBuilders {
		t.Run(b.name, func(t *testing.T) {
			tests := []struct {
				name  string
				cfg   func(w io.Writer) ignitelog.Config
				log   func(l *slog.Logger)
				check func(t *testing.T, out string)
			}{
				{
					name: "basic record fields",
					cfg:  func(w io.Writer) ignitelog.Config { return ignitelog.Config{Level: "info", Writer: w} },
					log:  func(l *slog.Logger) { l.Info("hello", "k", "v") },
					check: func(t *testing.T, out string) {
						if b.isJSON {
							m := parseJSONLine(t, out)
							if m["msg"] != "hello" || m["level"] != "INFO" || m["k"] != "v" {
								t.Errorf("json record = %v", m)
							}
						} else {
							for _, want := range []string{"level=INFO", "msg=hello", "k=v"} {
								if !strings.Contains(out, want) {
									t.Errorf("text output %q missing %q", out, want)
								}
							}
						}
					},
				},
				{
					name: "level filters records",
					cfg:  func(w io.Writer) ignitelog.Config { return ignitelog.Config{Level: "warn", Writer: w} },
					log: func(l *slog.Logger) {
						l.Info("suppressed")
						l.Warn("kept")
					},
					check: func(t *testing.T, out string) {
						if strings.Contains(out, "suppressed") {
							t.Errorf("info record should be filtered at warn level: %q", out)
						}
						if !strings.Contains(out, "kept") {
							t.Errorf("warn record missing: %q", out)
						}
						if b.isJSON {
							if m := parseJSONLine(t, out); m["level"] != "WARN" {
								t.Errorf("level = %v, want WARN", m["level"])
							}
						}
					},
				},
				{
					name: "add source when enabled",
					cfg:  func(w io.Writer) ignitelog.Config { return ignitelog.Config{AddSource: true, Writer: w} },
					log:  func(l *slog.Logger) { l.Info("with-source") },
					check: func(t *testing.T, out string) {
						if b.isJSON {
							m := parseJSONLine(t, out)
							src, ok := m["source"].(map[string]any)
							if !ok {
								t.Fatalf("source field missing or wrong shape: %v", m["source"])
							}
							fn, _ := src["function"].(string)
							if !strings.Contains(fn, "TestStdlibHandlers") {
								t.Errorf("source.function = %q, want TestStdlibHandlers", fn)
							}
						} else {
							if !strings.Contains(out, "source=") || !strings.Contains(out, "log_test.go") {
								t.Errorf("text output missing source: %q", out)
							}
						}
					},
				},
				{
					name: "add source disabled by default",
					cfg:  func(w io.Writer) ignitelog.Config { return ignitelog.Config{Writer: w} },
					log:  func(l *slog.Logger) { l.Info("no-source") },
					check: func(t *testing.T, out string) {
						if b.isJSON {
							m := parseJSONLine(t, out)
							if _, ok := m["source"]; ok {
								t.Errorf("unexpected source field: %v", m)
							}
						} else if strings.Contains(out, "source=") {
							t.Errorf("unexpected source in text output: %q", out)
						}
					},
				},
			}

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					var buf bytes.Buffer
					h, err := b.build(tt.cfg(&buf))
					if err != nil {
						t.Fatalf("build error: %v", err)
					}
					if h == nil {
						t.Fatal("build returned nil handler")
					}
					tt.log(slog.New(h))
					tt.check(t, buf.String())
				})
			}
		})
	}
}

func TestStdlibLevelVarAndErrors(t *testing.T) {
	for _, b := range stdlibBuilders {
		t.Run(b.name, func(t *testing.T) {
			tests := []struct {
				name  string
				cfg   func() ignitelog.Config
				log   func(l *slog.Logger, lv *slog.LevelVar)
				check func(t *testing.T, out string, lv *slog.LevelVar)
			}{
				{
					name: "dynamic level var applied at runtime",
					cfg: func() ignitelog.Config {
						return ignitelog.Config{LevelVar: newLevelVar(slog.LevelDebug)}
					},
					log: func(l *slog.Logger, lv *slog.LevelVar) {
						l.Debug("debug-msg")
						lv.Set(slog.LevelError)
						l.Warn("warn-msg")
						l.Error("error-msg")
					},
					check: func(t *testing.T, out string, _ *slog.LevelVar) {
						if !strings.Contains(out, "debug-msg") {
							t.Errorf("debug record missing before raise: %q", out)
						}
						if strings.Contains(out, "warn-msg") {
							t.Errorf("warn record should be filtered after raise: %q", out)
						}
						if !strings.Contains(out, "error-msg") {
							t.Errorf("error record missing: %q", out)
						}
					},
				},
				{
					name: "empty level keeps provided level var current level",
					cfg: func() ignitelog.Config {
						return ignitelog.Config{LevelVar: newLevelVar(slog.LevelWarn)}
					},
					log: func(l *slog.Logger, _ *slog.LevelVar) {
						l.Info("info-msg")
						l.Warn("warn-msg")
					},
					check: func(t *testing.T, out string, _ *slog.LevelVar) {
						if strings.Contains(out, "info-msg") {
							t.Errorf("info record should be filtered: %q", out)
						}
						if !strings.Contains(out, "warn-msg") {
							t.Errorf("warn record missing: %q", out)
						}
					},
				},
				{
					name: "non-empty level overrides provided level var",
					cfg: func() ignitelog.Config {
						return ignitelog.Config{Level: "debug", LevelVar: newLevelVar(slog.LevelError)}
					},
					log: func(l *slog.Logger, _ *slog.LevelVar) {
						l.Debug("debug-msg")
					},
					check: func(t *testing.T, out string, lv *slog.LevelVar) {
						if !strings.Contains(out, "debug-msg") {
							t.Errorf("debug record missing: %q", out)
						}
						if lv.Level() != slog.LevelDebug {
							t.Errorf("LevelVar level = %v, want DEBUG", lv.Level())
						}
					},
				},
			}

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					var buf bytes.Buffer
					cfg := tt.cfg()
					cfg.Writer = &buf
					h, err := b.build(cfg)
					if err != nil {
						t.Fatalf("build error: %v", err)
					}
					tt.log(slog.New(h), cfg.LevelVar)
					tt.check(t, buf.String(), cfg.LevelVar)
				})
			}

			t.Run("invalid level returns error", func(t *testing.T) {
				h, err := b.build(ignitelog.Config{Level: "verbose", Writer: io.Discard})
				if err == nil {
					t.Fatal("build() error = nil, want error")
				}
				if h != nil {
					t.Errorf("build() handler = %v, want nil", h)
				}
			})

			t.Run("nil writer defaults without error", func(t *testing.T) {
				h, err := b.build(ignitelog.Config{})
				if err != nil {
					t.Fatalf("build() error = %v", err)
				}
				if h == nil {
					t.Fatal("build() handler = nil")
				}
			})
		})
	}
}

func TestNewHandlerWithStdlibBuilder(t *testing.T) {
	for _, b := range stdlibBuilders {
		t.Run(b.name, func(t *testing.T) {
			var buf bytes.Buffer
			h, flush, err := ignitelog.NewHandler(b.build, ignitelog.Config{
				Level:  "debug",
				Writer: &buf,
			})
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			if flush == nil {
				t.Fatal("Flushable = nil")
			}
			slog.New(h).Debug("through-new-handler", "n", 1)
			out := buf.String()
			if !strings.Contains(out, "through-new-handler") {
				t.Fatalf("output missing message: %q", out)
			}
			if b.isJSON {
				m := parseJSONLine(t, out)
				if m["level"] != "DEBUG" || m["n"] != float64(1) {
					t.Errorf("json record = %v", m)
				}
			}
		})
	}
}

func TestCloser(t *testing.T) {
	var _ interface{ Close(context.Context) error } = ignitelog.Closer{}
	var _ interface{ Close(context.Context) error } = &ignitelog.Closer{}

	boom := errors.New("flush failed")
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name      string
		newCloser func() (ignitelog.Closer, *int)
		ctx       context.Context
		wantErr   error
		wantCalls int
	}{
		{
			name: "nil flushable is no-op",
			newCloser: func() (ignitelog.Closer, *int) {
				return ignitelog.Closer{}, nil
			},
			ctx:       context.Background(),
			wantCalls: 0,
		},
		{
			name: "flush success",
			newCloser: func() (ignitelog.Closer, *int) {
				calls := 0
				f := flushableFunc(func() error {
					calls++
					return nil
				})
				return ignitelog.Closer{F: f}, &calls
			},
			ctx:       context.Background(),
			wantCalls: 1,
		},
		{
			name: "flush error propagated",
			newCloser: func() (ignitelog.Closer, *int) {
				calls := 0
				f := flushableFunc(func() error {
					calls++
					return boom
				})
				return ignitelog.Closer{F: f}, &calls
			},
			ctx:       context.Background(),
			wantErr:   boom,
			wantCalls: 1,
		},
		{
			name: "canceled ctx still flushes",
			newCloser: func() (ignitelog.Closer, *int) {
				calls := 0
				f := flushableFunc(func() error {
					calls++
					return nil
				})
				return ignitelog.Closer{F: f}, &calls
			},
			ctx:       canceled,
			wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			closer, calls := tt.newCloser()
			err := closer.Close(tt.ctx)
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("Close() error = %v, want nil", err)
				}
			} else if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Close() error = %v, want %v", err, tt.wantErr)
			}
			if calls != nil && *calls != tt.wantCalls {
				t.Errorf("flush calls = %d, want %d", *calls, tt.wantCalls)
			}
		})
	}
}
