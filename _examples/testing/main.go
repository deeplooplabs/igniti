package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"syscall"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
	"github.com/deeplooplabs/igniti/contrib/builtin/health"
	ignitihttp "github.com/deeplooplabs/igniti/contrib/builtin/http"
)

// 本示例的重点是 app_test.go（测试范式）；main.go 只是让它也能直接 go run 起来观察。
func main() {
	h := igniti.NewHealth()

	// 用 mux 把同一个 Health 暴露到真实端口 18081，便于手动 curl 探针。
	ready, err := health.ReadinessHandler(h) // 默认选项下不可能失败；装配期尽快暴露错误
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /healthz/live", health.LivenessHandler(h))
	mux.Handle("GET /healthz/ready", ready)
	ln, err := net.Listen("tcp", "127.0.0.1:18081")
	if err != nil {
		panic(err)
	}
	probeUnit := igniti.Named("probe-http", ignitihttp.New(&http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}, ln))

	deps := Deps{
		Health: h,
		Clock:  clock.Real(),
		// 探针 HTTP 也作为 ExtraUnit 并入同一个 Health 监督（shutdown 时一起优雅停）。
		ExtraUnits: []igniti.Unit{probeUnit},
	}
	if err := run(context.Background(), Config{Interval: 2 * time.Second}, deps,
		igniti.WithLogger(slog.New(slog.NewTextHandler(os.Stderr, nil))),
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM),
	); err != nil {
		os.Exit(1)
	}
}
