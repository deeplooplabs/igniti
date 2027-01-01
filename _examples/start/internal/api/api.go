// Package api 是业务 HTTP 接口：三条路由，背后是 kv.Store。
//
// 同一组路由支持两种装配形态：
//   - 手工装配：Mount 把路由注册到 HTTP starter 的路由器上（webstarter.Server.Mux）；
//   - Google Wire：NewHandler 产出根 http.Handler，作为一个 provider 交给 webstarter.Provide。
//
// 探针不在这里：它们由 HTTP starter 在 Build 时挂上（GET /healthz/live、GET /healthz/ready）。
package api

import (
	"log/slog"
	"net/http"

	"github.com/deeplooplabs/orbit/_examples/start/internal/kv"
	"github.com/deeplooplabs/orbit/contrib/web"
)

// Config 是业务接口的配置段（api）。
type Config struct {
	// Greeting 是 GET /hello 返回的问候语。
	Greeting string `yaml:"greeting" env:"EX_START_GREETING"`
}

// NewHandler 返回业务路由的根 handler——Wire provider 的形状：整个 handler 是依赖图里的一个产物，
// 由 webstarter.Provide 挂到 /。
func NewHandler(cfg Config, store *kv.Store, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	Mount(mux, cfg, store, logger)
	return mux
}

// Mount 把业务路由注册到 mux 上。手工装配时 mux 就是 HTTP starter 的路由器：
// 业务路由与健康探针在同一棵路由树里，过同一条中间件链。
func Mount(mux *http.ServeMux, cfg Config, store *kv.Store, logger *slog.Logger) {
	// handler 返回 5xx 时，原始错误记到装配层的日志器上，而不是 slog.Default()。
	handle := func(fn web.Handler) http.Handler {
		return web.Handle(fn, web.WithHandlerLogger(logger))
	}
	mux.Handle("GET /hello", handle(hello(cfg)))
	mux.Handle("GET /kv/{key}", handle(get(store)))
	mux.Handle("PUT /kv/{key}", handle(put(store)))
}

type helloResponse struct {
	Message string `json:"message"`
}

func hello(cfg Config) web.Handler {
	return func(w http.ResponseWriter, _ *http.Request) error {
		return web.JSON(w, http.StatusOK, helloResponse{Message: cfg.Greeting})
	}
}

type kvResponse struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	Source string `json:"source"` // 命中的库：main 或 archive
}

// get 读一个键。主库没有的键会落到归档库，响应里的 source 说明值来自哪一个。
func get(store *kv.Store) web.Handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		key := r.PathValue("key")
		value, source, err := store.Get(r.Context(), key)
		if err != nil {
			return err // 不带 *Problem 的错误：Handle 记下原始错误、回 500，不把内部细节泄给客户端
		}
		if source == "" {
			return web.Errorf(http.StatusNotFound, "key %q not found", key)
		}
		return web.JSON(w, http.StatusOK, kvResponse{Key: key, Value: value, Source: source})
	}
}

type putRequest struct {
	Value string `json:"value"`
}

// put 写一个键：请求体 {"value": "..."}，严格解码（空体、非法 JSON、未知字段都是 400）。
func put(store *kv.Store) web.Handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		var body putRequest
		if err := web.Decode(r, &body); err != nil {
			return err // *Problem：400，由 Handle 原样写出
		}
		if body.Value == "" {
			return web.Errorf(http.StatusBadRequest, "value must not be empty")
		}
		if err := store.Put(r.Context(), r.PathValue("key"), body.Value); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
}
