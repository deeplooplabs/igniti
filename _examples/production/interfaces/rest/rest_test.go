package rest_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/_examples/production/application/orderapp"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
	"github.com/deeplooplabs/igniti/_examples/production/infrastructure/ordermem"
	"github.com/deeplooplabs/igniti/_examples/production/interfaces/rest"
	"github.com/deeplooplabs/igniti/_examples/production/internal/testutil"
	"github.com/deeplooplabs/igniti/contrib/web"
)

// newServer 用真实的用例服务起一个 HTTP 测试服务；探针挂在一个尚未运行的 Health 上
// （把 Health 推到 running 的是 igniti.Run，那条路径由根包的端到端测试覆盖）。
func newServer(t *testing.T, repo order.Repository) (*httptest.Server, *testutil.LogRecorder) {
	t.Helper()
	logs := testutil.NewLogRecorder()
	srv := httptest.NewServer(rest.Handler(orderapp.NewService(repo), igniti.NewHealth(), logs.Logger()))
	t.Cleanup(srv.Close)
	return srv, logs
}

// do 发一个请求，返回响应与读好的响应体。
func do(t *testing.T, method, url, body string) (*http.Response, string) {
	t.Helper()
	res, err := http.DefaultClient.Do(mustRequest(t, method, url, body))
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("%s %s: read body: %v", method, url, err)
	}
	return res, string(raw)
}

func mustRequest(t *testing.T, method, url, body string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	return req
}

// decode 把响应体解码进 v，并顺带断言 Content-Type。
func decode(t *testing.T, res *http.Response, body, contentType string, v any) {
	t.Helper()
	if got := res.Header.Get("Content-Type"); got != contentType {
		t.Errorf("Content-Type = %q, want %q", got, contentType)
	}
	if err := json.Unmarshal([]byte(body), v); err != nil {
		t.Fatalf("decode response %q: %v", body, err)
	}
}

func TestCreateAndGetOrder(t *testing.T) {
	srv, _ := newServer(t, ordermem.New())

	res, body := do(t, http.MethodPost, srv.URL+"/orders", `{"amount":4200}`)
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("POST /orders = %d (%s), want 201", res.StatusCode, body)
	}
	// 线上的响应形状由接口层定义：就这四个字段，不跟着领域结构走。
	var created map[string]any
	decode(t, res, body, "application/json; charset=utf-8", &created)
	for _, key := range []string{"id", "amount", "status", "created_at"} {
		if _, ok := created[key]; !ok {
			t.Errorf("response %s has no %q field", body, key)
		}
	}
	if len(created) != 4 {
		t.Errorf("response %s has %d fields, want exactly id, amount, status, created_at", body, len(created))
	}
	id, _ := created["id"].(string)
	if id == "" {
		t.Fatalf("response %s has an empty order id", body)
	}
	if created["amount"] != float64(4200) || created["status"] != string(order.StatusCreated) {
		t.Errorf("response = %s, want amount 4200 and status %q", body, order.StatusCreated)
	}
	if _, err := time.Parse(time.RFC3339Nano, created["created_at"].(string)); err != nil {
		t.Errorf("response created_at %v is not an RFC 3339 timestamp: %v", created["created_at"], err)
	}
	// 中间件链生效：每个响应都带请求 ID。
	if res.Header.Get("X-Request-Id") == "" {
		t.Error("response has no X-Request-Id header")
	}

	res, body = do(t, http.MethodGet, srv.URL+"/orders/"+id, "")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /orders/%s = %d (%s), want 200", id, res.StatusCode, body)
	}
	var fetched map[string]any
	decode(t, res, body, "application/json; charset=utf-8", &fetched)
	if fetched["id"] != id || fetched["amount"] != float64(4200) || fetched["status"] != string(order.StatusCreated) {
		t.Errorf("GET response = %s, want the created order", body)
	}
}

func TestCreateOrderRejectsInvalidRequests(t *testing.T) {
	srv, _ := newServer(t, ordermem.New())
	tests := []struct {
		name       string
		body       string
		wantStatus int
		wantDetail string
	}{
		// 领域错误按语义映射：金额不合法是 422，不是 400 也不是 500。
		{"zero amount", `{"amount":0}`, http.StatusUnprocessableEntity, "amount must be positive"},
		{"negative amount", `{"amount":-5}`, http.StatusUnprocessableEntity, "amount must be positive"},
		{"unknown field", `{"amount":1,"extra":true}`, http.StatusBadRequest, "invalid request body"},
		{"malformed JSON", `{"amount":`, http.StatusBadRequest, "invalid request body"},
		{"empty body", ``, http.StatusBadRequest, "request body is empty"},
		{"body over the limit", `{"padding":"` + strings.Repeat("x", 2048) + `"}`, http.StatusRequestEntityTooLarge, "request body too large"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, body := do(t, http.MethodPost, srv.URL+"/orders", tt.body)
			if res.StatusCode != tt.wantStatus {
				t.Errorf("POST /orders = %d (%s), want %d", res.StatusCode, body, tt.wantStatus)
			}
			var problem web.Problem
			decode(t, res, body, "application/problem+json", &problem)
			if problem.Status != tt.wantStatus || !strings.Contains(problem.Detail, tt.wantDetail) {
				t.Errorf("problem = %+v, want status %d and detail containing %q", problem, tt.wantStatus, tt.wantDetail)
			}
		})
	}
}

func TestGetUnknownOrderIsNotFound(t *testing.T) {
	srv, _ := newServer(t, ordermem.New())
	res, body := do(t, http.MethodGet, srv.URL+"/orders/no-such-order", "")
	var problem web.Problem
	decode(t, res, body, "application/problem+json", &problem)
	if res.StatusCode != http.StatusNotFound || problem.Detail != "order not found" {
		t.Errorf("GET unknown order = %d %+v, want 404 %q", res.StatusCode, problem, "order not found")
	}
}

func TestProbes(t *testing.T) {
	srv, _ := newServer(t, ordermem.New())

	res, body := do(t, http.MethodGet, srv.URL+"/healthz/live", "")
	if res.StatusCode != http.StatusOK || !strings.Contains(body, `"status":"ok"`) {
		t.Errorf("liveness = %d (%s), want 200 ok", res.StatusCode, body)
	}
	// 还没 Run：Health 处于 starting，readiness 必须 503，不能提前放流量。
	res, body = do(t, http.MethodGet, srv.URL+"/healthz/ready", "")
	if res.StatusCode != http.StatusServiceUnavailable || !strings.Contains(body, `"status":"starting"`) {
		t.Errorf("readiness before Run = %d (%s), want 503 starting", res.StatusCode, body)
	}
}

// 5xx 不泄漏内部错误，但原始错误要记到注入的 logger 里（不是 slog.Default()）。
func TestInternalErrorsDoNotLeak(t *testing.T) {
	secret := errors.New(`pq: password authentication failed for user "igniti"`)
	srv, logs := newServer(t, failingRepo{err: secret})

	res, body := do(t, http.MethodPost, srv.URL+"/orders", `{"amount":1}`)
	if res.StatusCode != http.StatusInternalServerError {
		t.Fatalf("POST /orders = %d (%s), want 500", res.StatusCode, body)
	}
	var problem web.Problem
	decode(t, res, body, "application/problem+json", &problem)
	if problem.Title != "Internal Server Error" || problem.Detail != "" {
		t.Errorf("problem = %+v, want the generic 500 without a detail", problem)
	}
	if strings.Contains(body, "password") {
		t.Errorf("response %q leaks the internal error", body)
	}
	rec, ok := logs.Find(slog.LevelError, "web: handler failed")
	if !ok {
		t.Fatal("the 5xx was not logged")
	}
	if logged, _ := testutil.Attr(rec, "error"); !strings.Contains(logged.String(), secret.Error()) {
		t.Errorf("logged error = %q, want it to contain the original error", logged)
	}
}

// failingRepo 是一个每次调用都失败的仓储。
type failingRepo struct{ err error }

func (r failingRepo) Add(context.Context, *order.Order) (*order.Order, error)  { return nil, r.err }
func (r failingRepo) Find(context.Context, string) (*order.Order, error)       { return nil, r.err }
func (r failingRepo) Save(context.Context, *order.Order) (*order.Order, error) { return nil, r.err }

var _ order.Repository = failingRepo{}
