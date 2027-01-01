package api_test

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/deeplooplabs/orbit/_examples/start/internal/api"
	"github.com/deeplooplabs/orbit/_examples/start/internal/exampletest"
)

func TestHandler(t *testing.T) {
	store, _, _ := exampletest.NewStore(t)
	handler := api.NewHandler(api.Config{Greeting: "hi"}, store, slog.New(slog.NewTextHandler(io.Discard, nil)))

	// do 发请求并返回记录器；body 非空时按 JSON 请求体发。
	do := func(method, target, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	t.Run("hello", func(t *testing.T) {
		rec := do(http.MethodGet, "/hello", "")
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"message":"hi"`) {
			t.Errorf("GET /hello = %d %s, want 200 with the greeting", rec.Code, rec.Body.String())
		}
	})

	t.Run("put then get", func(t *testing.T) {
		if rec := do(http.MethodPut, "/kv/greeting", `{"value":"hello"}`); rec.Code != http.StatusNoContent {
			t.Fatalf("PUT /kv/greeting = %d %s, want 204", rec.Code, rec.Body.String())
		}
		var got struct {
			Key    string `json:"key"`
			Value  string `json:"value"`
			Source string `json:"source"`
		}
		rec := do(http.MethodGet, "/kv/greeting", "")
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("GET /kv/greeting = %d %s (%v)", rec.Code, rec.Body.String(), err)
		}
		if got.Key != "greeting" || got.Value != "hello" || got.Source != "main" {
			t.Errorf("GET /kv/greeting = %+v, want the stored value from main", got)
		}
	})

	t.Run("missing key is a 404 Problem", func(t *testing.T) {
		rec := do(http.MethodGet, "/kv/no-such-key", "")
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET a missing key = %d, want 404", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
			t.Errorf("Content-Type = %q, want application/problem+json", ct)
		}
	})

	// 请求体由 web.Decode 严格把关；业务校验（空值）走同一个 Problem 形状。
	t.Run("bad requests are 400 Problems", func(t *testing.T) {
		for name, body := range map[string]string{
			"empty body":    "",
			"not JSON":      `{value:`,
			"unknown field": `{"value":"x","extra":1}`,
			"empty value":   `{"value":""}`,
		} {
			rec := do(http.MethodPut, "/kv/greeting", body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("PUT with %s = %d %s, want 400", name, rec.Code, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/problem+json") {
				t.Errorf("PUT with %s: Content-Type = %q, want application/problem+json", name, ct)
			}
		}
	})

	t.Run("other methods are rejected", func(t *testing.T) {
		if rec := do(http.MethodPost, "/hello", ""); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST /hello = %d, want 405", rec.Code)
		}
		if rec := do(http.MethodGet, "/nowhere", ""); rec.Code != http.StatusNotFound {
			t.Errorf("GET /nowhere = %d, want 404", rec.Code)
		}
	})
}
