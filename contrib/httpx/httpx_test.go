package httpx_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/lynxland/ignite"
	"github.com/lynxland/ignite/contrib/httpx"
)

// 编译期保证：httpx.Server 满足 ignite.Unit（结构化类型，不需要 import 核心）。
var _ ignite.Unit = (*httpx.Server)(nil)

func TestUnit_ServeAndShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() = %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("hello"))
	})
	unit := httpx.Unit(&http.Server{Handler: mux}, ln)

	runDone := make(chan error, 1)
	go func() { runDone <- unit.Run(context.Background()) }()

	resp, err := http.Get("http://" + ln.Addr().String() + "/")
	if err != nil {
		t.Fatalf("GET = %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "hello" {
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

func TestUnit_RequiresServerAndListener(t *testing.T) {
	if err := httpx.Unit(nil, nil).Run(context.Background()); err == nil {
		t.Fatal("Run() = nil, want error")
	}
	if err := httpx.Unit(nil, nil).Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown() = %v, want nil", err)
	}
}
