// Package otel provides explicitly configured OpenTelemetry instrumentation for Igniti's web module.
package otel

import (
	"context"
	"errors"
	"net/http"

	"github.com/deeplooplabs/igniti/contrib/web"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Config carries only explicit OTel interfaces. All three are required to
// prevent accidental fallback to process-global providers or propagators.
type Config struct {
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Propagator     propagation.TextMapPropagator
}

// NewServerMiddleware creates an HTTP server middleware using the supplied
// tracer, meter, and propagator. It preserves the request passed to the
// application handler; no query-string values are added by this adapter.
func NewServerMiddleware(cfg Config) (web.Middleware, error) {
	opts, err := options(cfg)
	if err != nil {
		return nil, err
	}
	return web.Middleware(otelhttp.NewMiddleware("http.server", opts...)), nil
}

// NewTransport wraps base with HTTP client instrumentation. Pass the
// RoundTripper explicitly (for example http.DefaultTransport) so this adapter
// never chooses an application transport implicitly. The query and fragment
// are hidden from span attributes and the original query is restored before
// base receives the request.
func NewTransport(cfg Config, base http.RoundTripper) (http.RoundTripper, error) {
	if base == nil {
		return nil, errors.New("web/otel: nil base RoundTripper")
	}
	opts, err := options(cfg)
	if err != nil {
		return nil, err
	}
	instrumented := otelhttp.NewTransport(queryRestoringRoundTripper{next: base}, opts...)
	return querySanitizingRoundTripper{next: instrumented, idleCloser: base}, nil
}

type requestQueryKey struct{}

type requestQuery struct {
	rawQuery   string
	forceQuery bool
}

type querySanitizingRoundTripper struct {
	next       http.RoundTripper
	idleCloser http.RoundTripper
}

func (t querySanitizingRoundTripper) CloseIdleConnections() {
	if closer, ok := t.idleCloser.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func (t querySanitizingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return t.next.RoundTrip(req)
	}
	urlCopy := *req.URL
	query := requestQuery{rawQuery: urlCopy.RawQuery, forceQuery: urlCopy.ForceQuery}
	urlCopy.RawQuery = ""
	urlCopy.ForceQuery = false
	urlCopy.Fragment = ""
	urlCopy.RawFragment = ""

	ctx := context.WithValue(req.Context(), requestQueryKey{}, query)
	clone := req.Clone(ctx)
	clone.URL = &urlCopy
	return t.next.RoundTrip(clone)
}

type queryRestoringRoundTripper struct {
	next http.RoundTripper
}

func (t queryRestoringRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	query, ok := req.Context().Value(requestQueryKey{}).(requestQuery)
	if !ok || req.URL == nil {
		return t.next.RoundTrip(req)
	}
	urlCopy := *req.URL
	urlCopy.RawQuery = query.rawQuery
	urlCopy.ForceQuery = query.forceQuery
	clone := req.Clone(req.Context())
	clone.URL = &urlCopy
	return t.next.RoundTrip(clone)
}

func options(cfg Config) ([]otelhttp.Option, error) {
	if cfg.TracerProvider == nil {
		return nil, errors.New("web/otel: nil tracer provider")
	}
	if cfg.MeterProvider == nil {
		return nil, errors.New("web/otel: nil meter provider")
	}
	if cfg.Propagator == nil {
		return nil, errors.New("web/otel: nil propagator")
	}
	return []otelhttp.Option{
		otelhttp.WithTracerProvider(cfg.TracerProvider),
		otelhttp.WithMeterProvider(cfg.MeterProvider),
		otelhttp.WithPropagators(cfg.Propagator),
	}, nil
}
