package grpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	ignitigrpc "github.com/deeplooplabs/igniti/contrib/grpc"
)

// 不 import igniti：用结构化接口断言证明满足 Unit 形状。
type unitShape interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

var _ unitShape = (*ignitigrpc.Unit)(nil)

// jsonCodec 让测试不需要 protoc 生成代码即可测真实 gRPC 收发。
type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
func (jsonCodec) Name() string                    { return "json-test" }

type echoReq struct{ Message string }
type echoResp struct{ Message string }

type echoImpl struct {
	fn func(ctx context.Context, msg string) (string, error)
}

type echoServiceIface interface{}

var echoDesc = grpc.ServiceDesc{
	ServiceName: "test.Echo",
	HandlerType: (*echoServiceIface)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Say",
		Handler:    echoSayHandler,
	}},
}

func echoSayHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(echoReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	impl := srv.(*echoImpl)
	if interceptor == nil {
		out, err := impl.fn(ctx, in.Message)
		return &echoResp{Message: out}, err
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/test.Echo/Say"}
	handler := func(ctx context.Context, req any) (any, error) {
		out, err := impl.fn(ctx, req.(*echoReq).Message)
		return &echoResp{Message: out}, err
	}
	return interceptor(ctx, in, info, handler)
}

func startEcho(t *testing.T, fn func(ctx context.Context, msg string) (string, error)) (*ignitigrpc.Unit, net.Listener, *grpc.ClientConn, chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() = %v", err)
	}
	srv := grpc.NewServer(grpc.ForceServerCodec(jsonCodec{}))
	srv.RegisterService(&echoDesc, &echoImpl{fn: fn})
	u := ignitigrpc.New(srv, ln)

	conn, err := grpc.NewClient("passthrough:///"+ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient() = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	runDone := make(chan error, 1)
	go func() { runDone <- u.Run(context.Background()) }()
	return u, ln, conn, runDone
}

func say(ctx context.Context, conn *grpc.ClientConn, msg string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out := new(echoResp)
	err := conn.Invoke(ctx, "/test.Echo/Say", &echoReq{Message: msg}, out, grpc.ForceCodec(jsonCodec{}))
	return out.Message, err
}

func TestUnit_ServeAndGracefulShutdown(t *testing.T) {
	u, _, conn, runDone := startEcho(t, func(ctx context.Context, msg string) (string, error) {
		return "echo:" + msg, nil
	})

	got, err := say(context.Background(), conn, "hello")
	if err != nil || got != "echo:hello" {
		t.Fatalf("say = %q, %v", got, err)
	}

	sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := u.Shutdown(sctx); err != nil {
		t.Fatalf("Shutdown() = %v, want nil", err)
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown 后 Run 未返回")
	}

	// Shutdown 幂等
	if err := u.Shutdown(sctx); err != nil {
		t.Errorf("第二次 Shutdown() = %v, want nil", err)
	}
	// 关停后新请求应失败
	if _, err := say(context.Background(), conn, "again"); err == nil {
		t.Error("关停后 say 应失败")
	}
}

func TestUnit_GracefulStopWaitsInflight(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	u, _, conn, runDone := startEcho(t, func(ctx context.Context, msg string) (string, error) {
		close(started)
		<-release
		return "done:" + msg, nil
	})

	rpcDone := make(chan error, 1)
	go func() {
		got, err := say(context.Background(), conn, "slow")
		if err == nil && got != "done:slow" {
			err = fmt.Errorf("got %q, want done:slow", got)
		}
		rpcDone <- err
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler 未开始执行")
	}

	sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- u.Shutdown(sctx) }()

	// 在途请求未完成前，GracefulStop 不应返回
	select {
	case err := <-shutdownDone:
		t.Fatalf("在途 RPC 未完成时 Shutdown 提前返回：%v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	if err := <-rpcDone; err != nil {
		t.Fatalf("在途 RPC 未正常完成：%v", err)
	}
	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run() = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run 未返回")
	}
}

func TestUnit_BudgetExpiryForcesStop(t *testing.T) {
	var entered atomic.Bool
	u, _, conn, runDone := startEcho(t, func(ctx context.Context, msg string) (string, error) {
		entered.Store(true)
		<-ctx.Done() // 阻塞直到 RPC ctx 被强制断开
		return "", ctx.Err()
	})

	rpcDone := make(chan error, 1)
	go func() {
		_, err := say(context.Background(), conn, "stuck")
		rpcDone <- err
	}()

	deadline := time.Now().Add(2 * time.Second)
	for !entered.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !entered.Load() {
		t.Fatal("handler 未开始执行")
	}

	sctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := u.Shutdown(sctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("预算耗尽时 Shutdown() = %v, want DeadlineExceeded", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Shutdown 耗时过长：%v", d)
	}
	<-rpcDone
	select {
	case <-runDone:
	case <-time.After(time.Second):
		t.Fatal("Run 未返回")
	}
}

func TestUnit_RequiresServerAndListener(t *testing.T) {
	if err := ignitigrpc.New(nil, nil).Run(context.Background()); err == nil {
		t.Fatal("Run() = nil, want error")
	}
	if err := ignitigrpc.New(nil, nil).Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown() = %v, want nil", err)
	}
}
