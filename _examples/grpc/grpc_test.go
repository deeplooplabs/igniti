package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite"
	ignitegrpc "github.com/deeplooplabs/ignite/contrib/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func newTestConn(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(jsonCodec{})),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestGRPCServeAndGracefulStop(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := defaultConfig()
	cfg.GRPCAddr = "127.0.0.1:0"
	cfg.SelfClient = false
	cfg.ShutdownTimeout = 2 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, logger, Hooks{OnReady: func(a string) { ready <- a }},
			ignite.WithSignals()) // 测试显式关闭内建信号处理（extraOpts 追加在内建选项之后，覆盖）
	}()

	var addr string
	select {
	case addr = <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("grpc listener not ready")
	}

	conn := newTestConn(t, addr)
	for i := 0; i < 3; i++ {
		rctx, rcancel := context.WithTimeout(context.Background(), 2*time.Second)
		var reply HelloReply
		err := conn.Invoke(rctx, "/demo.Greeter/SayHello", &HelloRequest{Name: "ignite"}, &reply)
		rcancel()
		if err != nil {
			t.Fatalf("SayHello rpc %d failed: %v", i, err)
		}
		if reply.Message != "hello, ignite" {
			t.Fatalf("unexpected reply: %q", reply.Message)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("graceful shutdown returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("grpc server did not stop gracefully")
	}

	// 端口已关闭，不再接受新 TCP 连接。
	if c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("grpc port still accepting TCP connections after graceful shutdown")
	}
}

// 直接测 contrib/grpc.Unit 的 Shutdown 契约：预算耗尽时强制 srv.Stop() 并返回含 DeadlineExceeded 的错误。
func TestGRPCUnitShutdownBudgetReturnsDeadlineExceeded(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	slowEntered := make(chan struct{}, 1)
	srv := grpc.NewServer(grpc.ForceServerCodec(jsonCodec{}))
	srv.RegisterService(&greeterServiceDesc, &greeterImpl{logger: logger, slowEntered: slowEntered})

	u := ignitegrpc.New(srv, ln)
	runDone := make(chan error, 1)
	go func() { runDone <- u.Run(context.Background()) }()

	conn := newTestConn(t, ln.Addr().String())
	go func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer rcancel()
		var reply HelloReply
		_ = conn.Invoke(rctx, "/demo.Greeter/SayHello", &HelloRequest{Name: "slow"}, &reply)
	}()

	select {
	case <-slowEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("slow handler was not entered")
	}

	sctx, scancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	start := time.Now()
	err = u.Shutdown(sctx)
	elapsed := time.Since(start)
	scancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected u.Shutdown to return DeadlineExceeded on budget exhaustion, got: %v", err)
	}
	if elapsed > 400*time.Millisecond {
		t.Fatalf("u.Shutdown took %v, expected ~100ms budget", elapsed)
	}

	// 后台强制 Stop 完成后 Run 退出（grpc.ErrServerStopped 归一化为 nil）。
	select {
	case rerr := <-runDone:
		if rerr != nil {
			t.Fatalf("u.Run returned error after forced Stop: %v", rerr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("u.Run did not exit after budget-exhausted Stop")
	}
}

// 通过 ignite.Run 测预算协调：ignite.WithShutdownTimeout 给整个停止阶段一个有界上界，
// 不会因为慢 RPC 睡 500ms 就把进程关停拖住 500ms，超时未完成会如实计入 Run 返回值。
func TestGRPCInIgniteRunBudgetBoundsShutdown(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := defaultConfig()
	cfg.GRPCAddr = "127.0.0.1:0"
	cfg.SelfClient = false
	cfg.ShutdownTimeout = 100 * time.Millisecond // 远小于 slow handler 的 500ms

	slowEntered := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, logger, Hooks{OnReady: func(a string) { ready <- a }, SlowEntered: slowEntered},
			ignite.WithSignals()) // 测试显式关闭内建信号处理（extraOpts 追加在内建选项之后，覆盖）
	}()

	var addr string
	select {
	case addr = <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("grpc listener not ready")
	}

	conn := newTestConn(t, addr)
	go func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer rcancel()
		var reply HelloReply
		_ = conn.Invoke(rctx, "/demo.Greeter/SayHello", &HelloRequest{Name: "slow"}, &reply)
	}()

	select {
	case <-slowEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("slow handler was not entered")
	}

	start := time.Now()
	cancel()
	select {
	case err := <-done:
		elapsed := time.Since(start)
		// 停止预算超时的如实报错：未退出/未完成 Shutdown 的数量错误会计入聚合（见 docs/DESIGN.md §7 错误表）。
		if err == nil || !strings.Contains(err.Error(), "timeout") {
			t.Fatalf("expected bounded shutdown timeout error from ignite.Run, got: %v", err)
		}
		if elapsed > 400*time.Millisecond {
			t.Fatalf("ignite.Run shutdown took %v, should be bounded around 100ms ShutdownTimeout instead of 500ms RPC", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ignite.Run did not return within shutdown budget bound")
	}
}
