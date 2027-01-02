package webstart

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit/contrib/start"
	"github.com/deeplooplabs/orbit/contrib/web"
)

// 零值不传选项、取 contrib/web 的默认值；显式值原样到达 *http.Server。
func TestConfig_ServerOptions(t *testing.T) {
	cases := []struct {
		name                      string
		cfg                       Config
		header, read, write, idle time.Duration
	}{
		{
			name:   "零值取 web.NewServer 的默认值",
			cfg:    Config{},
			header: web.DefaultReadHeaderTimeout,
			idle:   web.DefaultIdleTimeout,
		},
		{
			name:   "显式值",
			cfg:    Config{ReadHeaderTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 3 * time.Second, IdleTimeout: 4 * time.Second},
			header: time.Second,
			read:   2 * time.Second,
			write:  3 * time.Second,
			idle:   4 * time.Second,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			opts, err := c.cfg.serverOptions()
			if err != nil {
				t.Fatalf("serverOptions() = %v", err)
			}
			srv, err := web.NewServer(http.NewServeMux(), opts...)
			if err != nil {
				t.Fatalf("web.NewServer() = %v", err)
			}
			if srv.ReadHeaderTimeout != c.header || srv.ReadTimeout != c.read || srv.WriteTimeout != c.write || srv.IdleTimeout != c.idle {
				t.Errorf("超时 = %s / %s / %s / %s, want %s / %s / %s / %s（header / read / write / idle）",
					srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout,
					c.header, c.read, c.write, c.idle)
			}
		})
	}
}

// Build 把四个超时真正装到了交给 unit 的 server 上。
func TestServer_Build_TimeoutsReachServer(t *testing.T) {
	type appConfig struct {
		start.Config
		HTTP Config
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boot, abort, err := start.New(ctx, appConfig{HTTP: Config{
		Addr:              "127.0.0.1:0",
		ReadHeaderTimeout: time.Second,
		ReadTimeout:       2 * time.Second,
		WriteTimeout:      3 * time.Second,
		IdleTimeout:       4 * time.Second,
	}}, start.WithWriter(io.Discard), start.Provide(
		func(cfg Config, b *start.Bootstrap) (*Server, error) { return New(cfg, b, nil) },
	))
	if err != nil {
		t.Fatalf("start.New() = %v", err)
	}
	defer abort()

	srv := start.Resolve[*Server](boot).srv
	if srv == nil {
		t.Fatal("Build 之后 s.srv = nil")
	}
	if srv.ReadHeaderTimeout != time.Second || srv.ReadTimeout != 2*time.Second || srv.WriteTimeout != 3*time.Second || srv.IdleTimeout != 4*time.Second {
		t.Errorf("server 超时 = %s / %s / %s / %s, want 1s / 2s / 3s / 4s",
			srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}
	if srv.Handler == nil {
		t.Error("server.Handler = nil")
	}
}

// 中间件链：不写 = 默认链，显式空 = 一个都不装，其余按书写顺序；名字与链一一对应。
func TestConfig_Middlewares(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cases := []struct {
		name string
		mws  []Middleware
		want []string
	}{
		{"不写 = 默认链", nil, []string{"request_id", "access_log", "recover"}},
		{"显式空 = 一个都不装", []Middleware{}, nil},
		{
			name: "按书写顺序",
			mws: []Middleware{
				{Timeout: &TimeoutConfig{Duration: time.Second}},
				{RequestID: true},
				{MaxBody: &MaxBodyConfig{Limit: 1}},
				{AccessLog: true},
				{Recover: true},
			},
			want: []string{"timeout", "request_id", "max_body", "access_log", "recover"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mws, names, err := (Config{Middlewares: c.mws}).middlewares(logger)
			if err != nil {
				t.Fatalf("middlewares() = %v", err)
			}
			if !slices.Equal(names, c.want) {
				t.Errorf("名字 = %v, want %v", names, c.want)
			}
			if len(mws) != len(c.want) {
				t.Errorf("链长 = %d, want %d", len(mws), len(c.want))
			}
		})
	}
}
