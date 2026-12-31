package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/_examples/production/internal/testutil"
	"github.com/deeplooplabs/igniti/ignititest"
)

// 端到端：装配点把各层接起来之后，一次下单走完全链路——
//
//	POST /orders → PostgreSQL（订单与 outbox 事件同一事务）→ outbox relay → Kafka
//	→ 消费者 ConfirmOrder → PostgreSQL → GET /orders/{id} 读到 confirmed
//
// 它验证的是装配；每一层自己的行为由该层包里的测试覆盖。
func TestRunServesOrdersEndToEnd(t *testing.T) {
	testutil.ComposeStack(t)
	cfg := Default()
	cfg.HTTP.Addr = "127.0.0.1:" + freePort(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, ignititest.Logger(t), igniti.WithSignals()) }() // 测试进程里关闭信号监听
	var stop sync.Once                                                                // 测试体与 t.Cleanup 都可能来停，只能停一次
	t.Cleanup(func() { stop.Do(func() { cancel(); <-done }) })

	base := "http://" + cfg.HTTP.Addr
	// 迁移、集群握手、消费组加入都在启动期；readiness 变 200 之前不接流量。
	testutil.WaitFor(t, 60*time.Second, "readiness to pass", func() bool {
		return get(t, base+"/healthz/ready", nil) == http.StatusOK
	})
	var ready struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}
	if code := get(t, base+"/healthz/ready", &ready); code != http.StatusOK {
		t.Fatalf("readiness went from 200 back to %d", code)
	}
	// 探针项就是装配点显式注册的那两个外部依赖。
	if ready.Status != "ok" || len(ready.Checks) != 2 || ready.Checks["postgres"] != "ok" || ready.Checks["kafka"] != "ok" {
		t.Errorf("readiness = %+v, want status ok with postgres and kafka passing", ready)
	}

	// 下单：请求只等 PostgreSQL，不等 Kafka。
	var created struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	if code := post(t, base+"/orders", `{"amount":4200}`, &created); code != http.StatusCreated {
		t.Fatalf("POST /orders = %d, want 201", code)
	}
	if created.ID == "" {
		t.Fatal("POST /orders returned an empty order id")
	}
	var order struct {
		ID     string `json:"id"`
		Amount int64  `json:"amount"`
		Status string `json:"status"`
	}
	if code := get(t, base+"/orders/"+created.ID, &order); code != http.StatusOK || order.ID != created.ID || order.Amount != 4200 {
		t.Fatalf("GET /orders/%s = %d %+v, want the created order", created.ID, code, order)
	}

	// 事件链路是异步的：relay 轮询 outbox 发到 Kafka，消费者读到后确认订单。
	testutil.WaitFor(t, 60*time.Second, "the order to be confirmed through Kafka", func() bool {
		return get(t, base+"/orders/"+created.ID, &order) == http.StatusOK && order.Status == "confirmed"
	})
	if code := get(t, base+"/orders/no-such-order", nil); code != http.StatusNotFound {
		t.Errorf("GET unknown order = %d, want 404", code)
	}

	// 优雅关停：units 并发 Down、closers 逆序 Close，run 返回 nil。
	var err error
	stop.Do(func() { cancel(); err = <-done })
	if err != nil {
		t.Fatalf("run returned %v after its context was cancelled, want nil", err)
	}
	// Run 返回后 Wire 的 cleanup 链已经跑完：监听已经关了。
	if code := get(t, base+"/healthz/live", nil); code != 0 {
		t.Errorf("the HTTP server still answered %d after run returned", code)
	}
}

// 依赖连不上：装配当场失败（不带病启动），错误原样返回，已经拿到的资源被 Wire 的 cleanup 链释放。
// 监听比连接池先建立，所以它是最该被释放的那一个。
func TestRunFailsFastWhenADependencyIsDown(t *testing.T) {
	cfg := Default()
	cfg.HTTP.Addr = "127.0.0.1:" + freePort(t)
	cfg.Postgres.DSN = "postgres://igniti:igniti@127.0.0.1:1/igniti?sslmode=disable" // 这个端口上没有数据库

	err := run(context.Background(), cfg, ignititest.Logger(t), igniti.WithSignals())
	if err == nil || !strings.Contains(err.Error(), "postgres: ping") {
		t.Fatalf("run error = %v, want the ping failure of the unreachable database", err)
	}
	ln, err := net.Listen("tcp", cfg.HTTP.Addr)
	if err != nil {
		t.Fatalf("the listener is still held after the failed assembly: %v", err)
	}
	ln.Close()
}

// 关停顺序是装配点的决定，igniti.Run 只管按登记的逆序执行。这里用真实的 igniti.Run 核对最终顺序：
// 先关 Publishers——Sender 的关闭错误由它的所有者上报——再关集群连接兜底。
func TestShutdownClosesPublishersBeforeBrokers(t *testing.T) {
	var closed []string // closer 由 Run 串行调用，没有并发
	recorder := func(name string) igniti.Closer {
		return igniti.CloseFunc(func(context.Context) error {
			closed = append(closed, name)
			return nil
		})
	}
	units := []igniti.Unit{igniti.UnitFunc(func(context.Context) error { return nil })} // 立刻自然完成：Run 随即进入关停

	err := igniti.Run(context.Background(), units,
		igniti.WithLogger(ignititest.Logger(t)),
		igniti.WithSignals(), // 测试进程里关闭信号监听
		igniti.WithClosers(shutdownClosers(recorder("brokers"), recorder("publishers"))...),
	)
	if err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	if want := []string{"publishers", "brokers"}; !slices.Equal(closed, want) {
		t.Errorf("closers ran in the order %v, want %v", closed, want)
	}
}

// get 发 GET，post 发 POST；out 不为 nil 时把 JSON 响应解码进去。
// 连接失败（服务还没起或已经停了）时返回 0。
func get(t *testing.T, url string, out any) int {
	t.Helper()
	return do(t, http.MethodGet, url, "", out)
}

func post(t *testing.T, url, body string, out any) int {
	t.Helper()
	return do(t, http.MethodPost, url, body, out)
}

func do(t *testing.T, method, url, body string, out any) int {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new %s request to %s: %v", method, url, err)
	}
	client := http.Client{Timeout: 5 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("%s %s: read body: %v", method, url, err)
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("%s %s: decode %q: %v", method, url, raw, err)
		}
	}
	return res.StatusCode
}

// freePort 挑一个当前空闲的本地端口交给 run 去 Listen。
func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on an ephemeral port: %v", err)
	}
	defer ln.Close()
	return strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
}
