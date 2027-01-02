package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/orderapp"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/domain/order"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/ordermem"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/postgres"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/consumer"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/rest"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/internal/testutil"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	kafkastart "github.com/deeplooplabs/orbit/contrib/messaging/kafka/start"
	"github.com/deeplooplabs/orbit/contrib/start"
	webstart "github.com/deeplooplabs/orbit/contrib/web/start"
	"github.com/deeplooplabs/orbit/orbittest"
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
	cfg.Orbit.Server.HTTP.Addr = "127.0.0.1:" + freePort(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, orbit.WithSignals()) }() // 测试进程里关闭信号监听
	var stop sync.Once                                         // 测试体与 t.Cleanup 都可能来停，只能停一次
	t.Cleanup(func() { stop.Do(func() { cancel(); <-done }) })

	base := "http://" + cfg.Orbit.Server.HTTP.Addr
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
	// 探针项由 starter 登记，各管各的外部依赖：数据库一项、Kafka 一项。
	if ready.Status != "ok" || len(ready.Checks) != 2 || ready.Checks["db.main"] != "ok" || ready.Checks["kafka"] != "ok" {
		t.Errorf("readiness = %+v, want status ok with db.main and kafka passing", ready)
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
	var fetched struct {
		ID     string `json:"id"`
		Amount int64  `json:"amount"`
		Status string `json:"status"`
	}
	if code := get(t, base+"/orders/"+created.ID, &fetched); code != http.StatusOK || fetched.ID != created.ID || fetched.Amount != 4200 {
		t.Fatalf("GET /orders/%s = %d %+v, want the created order", created.ID, code, fetched)
	}

	// 事件链路是异步的：relay 轮询 outbox 发到 Kafka，消费者读到后确认订单。
	testutil.WaitFor(t, 60*time.Second, "the order to be confirmed through Kafka", func() bool {
		return get(t, base+"/orders/"+created.ID, &fetched) == http.StatusOK && fetched.Status == "confirmed"
	})
	if code := get(t, base+"/orders/no-such-order", nil); code != http.StatusNotFound {
		t.Errorf("GET unknown order = %d, want 404", code)
	}

	// 优雅关停：units 并发 Down、收尾表逆序执行，run 返回 nil。
	var err error
	stop.Do(func() { cancel(); err = <-done })
	if err != nil {
		t.Fatalf("run returned %v after its context was cancelled, want nil", err)
	}
	// Run 返回时收尾已经做完：监听已经关了。
	if code := get(t, base+"/healthz/live", nil); code != 0 {
		t.Errorf("the HTTP server still answered %d after run returned", code)
	}
}

// 依赖连不上：装配当场失败（不带病启动），错误点名连不上的那个库。
// 数据库排在 Kafka 与 HTTP 前面启用，它失败时别的资源还没建，也就没有东西需要回滚。
func TestRunFailsFastWhenADependencyIsDown(t *testing.T) {
	cfg := Default()
	main := cfg.Orbit.Data.Database[postgres.Database]
	main.DSN = "postgres://orbit:orbit@127.0.0.1:1/orbit?sslmode=disable" // 这个端口上没有数据库
	cfg.Orbit.Data.Database[postgres.Database] = main

	err := run(context.Background(), cfg, orbit.WithSignals())
	if err == nil {
		t.Fatal("run succeeded with an unreachable database, want it to fail during assembly")
	}
	for _, want := range []string{`start: sql/start.New:`, `database "main"`, "ping"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("run error = %v, want it to contain %q: the sql starter's ping failure", err, want)
		}
	}
}

// HTTP 这一段不依赖任何外部服务，可以单独装配核对：web starter 按 orbit.server.http 的配置包住
// 适配器贡献的路由——中间件链、探针与监听都来自 starter，业务路由与 /healthz 落在同一棵路由树、
// 过同一条链。根 handler 不需要依赖图：start.Value 直接把成品包成一个 provider。
func TestWebStarterServesTheHandler(t *testing.T) {
	cfg := Default()
	cfg.Orbit.Server.HTTP.Addr = "127.0.0.1:0" // 系统分配端口：不与一个正在运行的示例实例抢 18090
	runCtx, cancel := context.WithCancel(context.Background())
	handler := rest.Handler(orderapp.NewService(ordermem.New()), orbittest.Logger(t))
	boot, abort, err := start.New(runCtx, cfg, start.Provide(webstart.New, start.Value(handler)))
	if err != nil {
		t.Fatalf("start.New: %v", err)
	}
	base := "http://" + start.Resolve[*webstart.Server](boot).Addr()

	done := make(chan error, 1)
	go func() { done <- boot.Run(orbit.WithSignals()) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run returned %v, want nil after its context was cancelled", err)
		}
		abort() // Run 已经返回：只负责最后一次刷日志
	})
	testutil.WaitFor(t, 10*time.Second, "readiness to pass", func() bool {
		return get(t, base+"/healthz/ready", nil) == http.StatusOK
	})

	// 探针由 starter 挂上。这一个装配里没有登记任何检查项，readiness 直接通过。
	for _, path := range []string{"/healthz/live", "/healthz/ready"} {
		res, body := request(t, http.MethodGet, base+path, "")
		if res.StatusCode != http.StatusOK || !strings.Contains(body, `"status":"ok"`) {
			t.Errorf("GET %s = %d (%s), want 200 ok", path, res.StatusCode, body)
		}
	}

	// 中间件链按配置来，整个路由树都过它：每个响应带请求 ID。
	res, body := request(t, http.MethodPost, base+"/orders", `{"amount":4200}`)
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("POST /orders = %d (%s), want 201", res.StatusCode, body)
	}
	if res.Header.Get("X-Request-Id") == "" {
		t.Error("the response has no X-Request-Id header: the configured middlewares do not wrap the handler")
	}
	// 超过 max_body.limit 的请求体被拒（limit 是 1 KiB）。
	res, body = request(t, http.MethodPost, base+"/orders", `{"padding":"`+strings.Repeat("x", 2048)+`"}`)
	if res.StatusCode != http.StatusRequestEntityTooLarge || !strings.Contains(body, "request body too large") {
		t.Errorf("POST an oversized body = %d (%s), want 413 request body too large", res.StatusCode, body)
	}
}

// 默认配置里订单事件的重试与死信去向，对着真实 Kafka 走一遍：订单不存在，每次尝试都失败；
// 重试耗尽后消息转投死信 topic，死信巡检把它记进日志——订阅既不停摆，也不悄悄确认它。
func TestFailedMessagesReachTheDeadLetterTopic(t *testing.T) {
	h := startKafkaOnly(t, ordermem.New())

	missing := "no-such-order-" + h.suffix // 栈是共享的：带上本次运行的编号，只认本次写进死信 topic 的那条
	h.publish(t, order.Created{OrderID: missing, Amount: 1})
	// 栈里的死信 topic 留着以前运行的消息，新消费组也会读到它们；这里按消息键只找这一条。
	testutil.WaitFor(t, 60*time.Second, "the poison message to reach the dead letter topic", func() bool {
		_, ok := h.deadLetter(missing)
		return ok
	})
	rec, _ := h.deadLetter(missing)
	for key, want := range map[string]string{"key": missing, "origin": order.CreatedEventName} {
		if got, _ := testutil.Attr(rec, key); got.String() != want {
			t.Errorf("logged %s = %q, want %q", key, got, want)
		}
	}
	if got, _ := testutil.Attr(rec, "error"); !strings.Contains(got.String(), "not found") {
		t.Errorf("logged error = %q, want the handler's error", got)
	}

	// 死信之后订阅照常工作。
	o := h.createOrder(t)
	h.publish(t, order.Created{OrderID: o.ID(), Amount: o.Amount()})
	testutil.WaitFor(t, 60*time.Second, "an order published after a dead letter to be confirmed", func() bool {
		return h.status(o.ID()) == order.StatusConfirmed
	})
}

// 关停时在途处理只有 consumer.inflight_timeout 这么长的排空窗口：到期即被取消。这次取消是真实发生的
// 收尾失败，Run 如实上报（messaging.ErrInflightTimeout）；被取消的消息不确认、不进死信，留给 Kafka 重投。
// 窗口来自配置：这里把它调成远小于默认值（5s）的一段，免得测试真的等上 5 秒。
func TestDrainWindowComesFromConfig(t *testing.T) {
	const window = 300 * time.Millisecond
	// 栈是共享的、消息会留着：卡住的订单 ID 带上本次运行的编号，死信 topic 里以前运行留下的消息不会被误认。
	repo := &blockingRepo{
		Repository: ordermem.New(),
		stuck:      "stuck-" + strconv.FormatInt(time.Now().UnixNano(), 10),
		entered:    make(chan struct{}, 1),
	}
	h := startKafkaOnly(t, repo, func(c *kafkastart.Subscription) { c.InflightTimeout = window })

	h.publish(t, order.Created{OrderID: repo.stuck, Amount: 1})
	select {
	case <-repo.entered:
	case <-time.After(60 * time.Second):
		t.Fatal("the event was never handled")
	}

	// 这次关停的返回值由下面断言，收尾不再要求它是 nil。
	h.claimsStopError = true
	begin := time.Now()
	err := h.stop()
	if !errors.Is(err, messaging.ErrInflightTimeout) {
		t.Fatalf("Run returned %v, want it to wrap messaging.ErrInflightTimeout", err)
	}
	if elapsed := time.Since(begin); elapsed < window || elapsed > window+10*time.Second {
		t.Errorf("Run returned after %s, want about the %s drain window from the config", elapsed, window)
	}
	if _, dead := h.deadLetter(repo.stuck); dead {
		t.Errorf("a message cancelled by the drain window was sent to the dead letter topic")
	}
}

// kafkaOnly 是只启用了 kafka starter 的一次运行：挂上了订单事件与死信巡检的 handler，Run 跑在后台，
// 另一头是往它的 topic 发事件的一个订单服务。
type kafkaOnly struct {
	boot   *start.Bootstrap
	k      *kafkastart.Kafka
	orders *orderapp.Service
	logs   *testutil.LogRecorder
	suffix string // 本次运行的消费组后缀

	claimsStopError bool // 测试自己断言 Run 的返回值时置位

	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
	stopErr  error
}

// startKafkaOnly 用示例默认配置里的 Kafka 段（指向 compose 栈）只启用 kafka starter。tune 改订单事件
// 端点的 consumer 块。消费组每次运行换新名字：新组从 earliest 读起，一定读得到测试刚发的事件。
func startKafkaOnly(t *testing.T, repo order.Repository, tune ...func(*kafkastart.Subscription)) *kafkaOnly {
	t.Helper()
	stack := testutil.ComposeStack(t)
	h := &kafkaOnly{
		orders: orderapp.NewService(repo),
		logs:   testutil.NewLogRecorder(),
		suffix: strconv.FormatInt(time.Now().UnixNano(), 10),
	}
	endpoints := Default().Orbit.Messaging.Kafka
	for name, ep := range endpoints {
		ep.Brokers = stack.Brokers
		if c := ep.Consumer; c != nil {
			c.Group += "-" + h.suffix
			if name == order.CreatedEventName {
				for _, f := range tune {
					f(c)
				}
			}
		}
		endpoints[name] = ep
	}
	// 传给 start.New 的 ctx 就是这次运行的生命周期：取消它，Run 按正常关停的顺序停下来。
	runCtx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.boot, h.k = testutil.StartKafka(t, runCtx, endpoints)
	if err := consumer.New(h.k, h.orders, h.logs.Logger()); err != nil {
		t.Fatalf("consumer.New: %v", err)
	}
	h.done = make(chan error, 1)
	go func() { h.done <- h.boot.Run(orbit.WithSignals()) }()
	// t.Cleanup 是 LIFO：先停 Run，之后才是 StartKafka 登记的 starter 收尾（关发布器与集群连接）。
	t.Cleanup(func() {
		if err := h.stop(); err != nil && !h.claimsStopError {
			t.Errorf("Run returned %v, want nil after a normal stop", err)
		}
	})
	return h
}

// stop 取消传给 start.New 的 ctx 并等 Run 返回——收到关停信号走的也是这条路；重复调用返回同一个结果。
// 测试要自己断言这个返回值时先把 claimsStopError 置位，收尾才不要求它是 nil。
func (h *kafkaOnly) stop() error {
	h.stopOnce.Do(func() {
		h.cancel()
		h.stopErr = <-h.done
	})
	return h.stopErr
}

// publish 往 order.created 发一条事件，消息键是订单 ID——线上就是这么发的。
func (h *kafkaOnly) publish(t *testing.T, ev order.Created) {
	t.Helper()
	payload, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal the order.created event: %v", err)
	}
	pub, err := h.k.Publisher(order.CreatedEventName)
	if err != nil {
		t.Fatalf("kafka.Publisher: %v", err)
	}
	if err := pub.Publish(context.Background(), messaging.NewMessage(payload, messaging.WithKey(ev.OrderID))); err != nil {
		t.Fatalf("publish the order.created event: %v", err)
	}
}

// deadLetter 返回死信巡检为某张订单记下的那条日志（消息键是订单 ID）；还没有时返回 false。
func (h *kafkaOnly) deadLetter(orderID string) (slog.Record, bool) {
	for _, rec := range h.logs.Records() {
		if rec.Level != slog.LevelWarn || rec.Message != "dead letter received" {
			continue
		}
		if key, _ := testutil.Attr(rec, "key"); key.String() == orderID {
			return rec, true
		}
	}
	return slog.Record{}, false
}

func (h *kafkaOnly) createOrder(t *testing.T) *order.Order {
	t.Helper()
	o, err := h.orders.CreateOrder(context.Background(), 4200)
	if err != nil {
		t.Fatalf("CreateOrder: %v", err)
	}
	return o
}

// status 返回订单当前的状态；读不到订单时返回空串。
func (h *kafkaOnly) status(orderID string) order.Status {
	o, err := h.orders.GetOrder(context.Background(), orderID)
	if err != nil {
		return ""
	}
	return o.Status()
}

// blockingRepo 把某一张订单的查询一直卡到 ctx 取消，用来把那条消息的处理卡在仓储里；其余订单照常。
type blockingRepo struct {
	order.Repository
	stuck   string
	entered chan struct{} // 那张订单第一次被查询时发一个信号（容量 1，不阻塞）
}

func (r *blockingRepo) Find(ctx context.Context, id string) (*order.Order, error) {
	if id != r.stuck {
		return r.Repository.Find(ctx, id)
	}
	select {
	case r.entered <- struct{}{}:
	default:
	}
	<-ctx.Done() // 排空窗口到期之前一直在处理
	return nil, ctx.Err()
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
	res, raw := request(t, method, url, body)
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal([]byte(raw), out); err != nil {
			t.Fatalf("%s %s: decode %q: %v", method, url, raw, err)
		}
	}
	return res.StatusCode
}

// request 发一个请求，返回响应（状态码与响应头由调用方看）和读好的响应体。
// 连接失败（服务还没起或已经停了）时状态码为 0。
func request(t *testing.T, method, url, body string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new %s request to %s: %v", method, url, err)
	}
	client := http.Client{Timeout: 5 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return &http.Response{}, ""
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("%s %s: read body: %v", method, url, err)
	}
	return res, string(raw)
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
