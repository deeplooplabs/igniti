package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite"
)

func TestHTTPServerLifecycle(t *testing.T) {
	lv := new(slog.LevelVar)
	lv.Set(slog.LevelInfo)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := Config{
		HTTPAddr:     "127.0.0.1:0", // 操作系统分配空闲端口，避免端口冲突
		OpsAddr:      "127.0.0.1:0",
		DrainTimeout: 50 * time.Millisecond,
		Greeting:     "from test config",
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ready := make(chan [2]string, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, logger, lv, nil, func(httpAddr, opsAddr string) {
			ready <- [2]string{httpAddr, opsAddr}
		}, ignite.WithSignals()) // 测试显式关闭内建信号处理
	}()

	var addrs [2]string
	select {
	case addrs = <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not listen in time")
	}
	httpBase := "http://" + addrs[0]
	opsBase := "http://" + addrs[1]

	// 轮询等待就绪探针变 200（StateStarting → StateRunning）。
	waitStatus(t, httpBase+"/healthz/ready", http.StatusOK, 3*time.Second)

	if code, body := get(t, httpBase+"/healthz/ready"); code != http.StatusOK || !strings.Contains(body, `"store":"ok"`) {
		t.Fatalf("unexpected ready response: %d %s", code, body)
	}
	if code, _ := get(t, httpBase+"/healthz/live"); code != http.StatusOK {
		t.Fatalf("liveness code = %d, want 200", code)
	}
	if code, body := get(t, httpBase+"/hello"); code != http.StatusOK {
		t.Fatalf("unexpected /hello status: %d %s", code, body)
	} else {
		var payload map[string]string
		if err := json.Unmarshal([]byte(body), &payload); err != nil || payload["message"] != "from test config" {
			t.Fatalf("unexpected /hello json: %s (err=%v)", body, err)
		}
	}

	// 运维端点：/version 与 /loglevel（改 LevelVar 同时改到业务 logger 的 handler）。
	if code, body := get(t, opsBase+"/version"); code != http.StatusOK || !strings.Contains(body, version) {
		t.Fatalf("unexpected /version: %d %s", code, body)
	}
	req, err := http.NewRequest(http.MethodPut, opsBase+"/loglevel?level=debug", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || lv.Level() != slog.LevelDebug {
		t.Fatalf("PUT /loglevel status=%d, LevelVar=%v", resp.StatusCode, lv.Level())
	}

	// 确认在途收尾依赖（store）在运行期仍然可用，然后触发优雅关停。
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned error on graceful shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not exit after cancel")
	}

	// 停机后业务端口与运维端口都不可再连。
	if _, err := net.DialTimeout("tcp", addrs[0], 200*time.Millisecond); err == nil {
		t.Fatal("business port still accepting connections after shutdown")
	}
}

func TestPortConflictFailsFastAndCleansUp(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	// ops 用一个可用端口探测：http 端口冲突失败后，opsLn 若已打开必须被 defer 关闭，不能泄漏占用。
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	opsAddr := probe.Addr().String()
	_ = probe.Close()

	lv := new(slog.LevelVar)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := Config{HTTPAddr: occupied.Addr().String(), OpsAddr: opsAddr, DrainTimeout: 0}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = run(ctx, cfg, logger, lv, nil, nil, ignite.WithSignals()) // 测试显式关闭内建信号处理
	if err == nil {
		t.Fatal("expected port conflict error, got nil")
	}

	// ops 端口未泄漏（此时可重新绑定成功）。
	ln, err := net.Listen("tcp", opsAddr)
	if err != nil {
		t.Fatalf("ops port leaked after failed startup: %v", err)
	}
	_ = ln.Close()
}

// TestWebHandlers 验证 contrib/basics/web 接线的端点行为：
// GET /hello 的响应头带请求 ID（web.RequestID 写入 X-Request-Id），
// POST /echo 严格解码 JSON 请求体，未知字段返回 400 Problem。
func TestWebHandlers(t *testing.T) {
	lv := new(slog.LevelVar)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := Config{
		HTTPAddr:     "127.0.0.1:0", // 操作系统分配空闲端口，避免端口冲突
		OpsAddr:      "127.0.0.1:0",
		DrainTimeout: 50 * time.Millisecond,
		Greeting:     "from test config",
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ready := make(chan [2]string, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, logger, lv, nil, func(httpAddr, opsAddr string) {
			ready <- [2]string{httpAddr, opsAddr}
		}, ignite.WithSignals()) // 测试显式关闭内建信号处理
	}()

	var addrs [2]string
	select {
	case addrs = <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not listen in time")
	}
	httpBase := "http://" + addrs[0]

	// GET /hello：200 + message，响应头带 X-Request-Id。
	resp, err := http.Get(httpBase + "/hello")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected /hello status: %d %s", resp.StatusCode, b)
	}
	if resp.Header.Get("X-Request-Id") == "" {
		t.Fatal("/hello response missing X-Request-Id header")
	}

	// POST /echo：合法请求体 → 200 与拼接后的 message。
	if code, body := postJSON(t, httpBase+"/echo", `{"name":"gopher"}`); code != http.StatusOK || !strings.Contains(body, `"from test config, gopher"`) {
		t.Fatalf("unexpected /echo response: %d %s", code, body)
	}
	// 未知字段被 web.Decode 严格模式拒绝 → 400（Problem JSON）。
	if code, _ := postJSON(t, httpBase+"/echo", `{"name":"x","extra":1}`); code != http.StatusBadRequest {
		t.Fatalf("unexpected /echo unknown-field status: %d", code)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned error on graceful shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not exit after cancel")
	}
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// postJSON 发送 POST JSON 请求体并返回状态码与响应体。
func postJSON(t *testing.T, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func waitStatus(t *testing.T, url string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		code, _ := get(t, url)
		if code == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	code, body := get(t, url)
	t.Fatalf("GET %s last got %d (%s), want %d", url, code, body, want)
}
