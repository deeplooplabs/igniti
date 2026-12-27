package http_test

import (
	"context"
	"io"
	"net"
	nethttp "net/http"
	"testing"
	"time"

	ignitihttp "github.com/deeplooplabs/igniti/contrib/builtin/http"
)

// 不 import igniti：用结构化接口断言即可证明满足 Unit 形状。
type unitShape interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

var _ unitShape = (*ignitihttp.Unit)(nil)

func TestNew_ServeAndShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() = %v", err)
	}

	mux := nethttp.NewServeMux()
	mux.HandleFunc("GET /", func(w nethttp.ResponseWriter, r *nethttp.Request) {
		_, _ = w.Write([]byte("hello"))
	})
	unit := ignitihttp.New(&nethttp.Server{Handler: mux}, ln)

	runDone := make(chan error, 1)
	go func() { runDone <- unit.Run(context.Background()) }()

	resp, err := nethttp.Get("http://" + ln.Addr().String() + "/")
	if err != nil {
		t.Fatalf("GET = %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != nethttp.StatusOK || string(body) != "hello" {
		t.Fatalf("GET = %d %q, want 200 hello", resp.StatusCode, body)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := unit.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run() = %v, want nil（ErrServerClosed 应归一化）", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown 后 Run 未返回")
	}

	// 幂等：Run 返回后再调 Shutdown 应安全
	if err := unit.Shutdown(ctx); err != nil {
		t.Errorf("重复 Shutdown() = %v, want nil", err)
	}
}

func TestNew_RequiresServerAndListener(t *testing.T) {
	if err := ignitihttp.New(nil, nil).Run(context.Background()); err == nil {
		t.Fatal("Run() = nil, want error")
	}
	if err := ignitihttp.New(nil, nil).Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown() = %v, want nil", err)
	}
}
