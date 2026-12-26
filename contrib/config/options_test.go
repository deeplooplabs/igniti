package config

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNewFileSource_DefaultPollInterval(t *testing.T) {
	s, err := NewFileSource("config.yaml")
	if err != nil {
		t.Fatalf("NewFileSource() = %v", err)
	}
	if s.o.interval != time.Second {
		t.Errorf("未传 WithPollInterval 时 interval = %v, want 1s", s.o.interval)
	}
	if s.o.logger != slog.Default() {
		t.Error("未传 WithLogger 时应使用 slog.Default()")
	}
}

func TestNewFileSource_PollIntervalMustBePositive(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want string
	}{
		{0, "config: poll interval must be > 0, got 0s"},
		{-time.Second, "config: poll interval must be > 0, got -1s"},
	}
	for _, tc := range cases {
		s, err := NewFileSource("config.yaml", WithPollInterval(tc.d))
		if err == nil {
			t.Errorf("WithPollInterval(%v) = nil error, want error", tc.d)
		}
		if s != nil {
			t.Errorf("WithPollInterval(%v) 错误时 source = %v, want nil", tc.d, s)
		}
		if err != nil && err.Error() != tc.want {
			t.Errorf("WithPollInterval(%v) err = %q, want %q", tc.d, err.Error(), tc.want)
		}
	}
}

func TestNewFileSource_EmptyPathIsError(t *testing.T) {
	s, err := NewFileSource("")
	if err == nil {
		t.Fatal("NewFileSource(\"\") = nil error, want error")
	}
	if s != nil {
		t.Errorf("错误时 source = %v, want nil", s)
	}
	if err.Error() != "config: empty file path" {
		t.Errorf("err = %q, want %q", err.Error(), "config: empty file path")
	}
}

func TestNewFileSource_WithLogger(t *testing.T) {
	custom := slog.New(slog.NewTextHandler(os.Stderr, nil))
	s, err := NewFileSource("config.yaml", WithLogger(custom))
	if err != nil {
		t.Fatalf("NewFileSource() = %v", err)
	}
	if s.o.logger != custom {
		t.Error("WithLogger 应原样注入")
	}

	s, err = NewFileSource("config.yaml", WithLogger(nil))
	if err != nil {
		t.Fatalf("NewFileSource(WithLogger(nil)) = %v", err)
	}
	if s.o.logger != slog.Default() {
		t.Error("WithLogger(nil) 应回落到 slog.Default()")
	}
}

// 未设置 WithOnError 时，apply 失败也必须记 Warn 日志（不能被静默丢弃）。
func TestWatch_LogsWarnWithoutOnError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("http_addr: \":8080\"\n"), 0o600); err != nil {
		t.Fatalf("WriteFile() = %v", err)
	}

	var mu sync.Mutex
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(lockedWriterFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	}), nil))

	src, err := NewFileSource(path, WithPollInterval(10*time.Millisecond), WithLogger(logger))
	if err != nil {
		t.Fatalf("NewFileSource() = %v", err)
	}

	// Watch 启动后先建立基线，再改写文件触发 apply。
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = os.WriteFile(path, []byte("http_addr: \":9090\"\n"), 0o600)
	}()

	if err := src.Watch(ctx, func(raw []byte) error { return errors.New("boom") }); err != nil {
		t.Fatalf("Watch() = %v, want nil", err)
	}

	mu.Lock()
	logged := buf.String()
	mu.Unlock()
	for _, want := range []string{"WARN", path, "boom"} {
		if !strings.Contains(logged, want) {
			t.Errorf("Warn 日志缺 %q，实际：%s", want, logged)
		}
	}
}

// lockedWriterFunc 把 func([]byte) (int, error) 适配为 io.Writer（加锁逻辑由调用方闭包提供）。
type lockedWriterFunc func(p []byte) (int, error)

func (f lockedWriterFunc) Write(p []byte) (int, error) { return f(p) }
