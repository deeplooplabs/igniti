package otel

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestServerMiddlewareUsesExplicitProvidersAndKeepsQueryPrivate(t *testing.T) {
	ctx := context.Background()
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	meterProvider := sdkmetric.NewMeterProvider()
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(ctx)
		_ = tracerProvider.Shutdown(ctx)
	})

	middleware, err := NewServerMiddleware(Config{
		TracerProvider: tracerProvider,
		MeterProvider:  meterProvider,
		Propagator:     propagation.TraceContext{},
	})
	if err != nil {
		t.Fatalf("NewServerMiddleware() error = %v", err)
	}

	parentTraceID, _ := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	var handlerSpan trace.SpanContext
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("token"); got != "SECRET_QUERY_TOKEN" {
			t.Errorf("handler query token = %q, want request query preserved", got)
		}
		handlerSpan = trace.SpanContextFromContext(r.Context())
		w.WriteHeader(http.StatusAccepted)
	}))

	request := httptest.NewRequest(http.MethodGet, "/orders?token=SECRET_QUERY_TOKEN", nil)
	request.Header.Set("traceparent", "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Errorf("response status = %d, want %d", response.Code, http.StatusAccepted)
	}
	if !handlerSpan.IsValid() || handlerSpan.TraceID() != parentTraceID {
		t.Errorf("handler span %v did not continue incoming trace %s", handlerSpan, parentTraceID)
	}

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want 1", len(spans))
	}
	if serialized := serializeSpans(spans); strings.Contains(serialized, "SECRET_QUERY_TOKEN") {
		t.Fatalf("server span leaked query value: %s", serialized)
	}
}

func TestClientTransportInstrumentsRequests(t *testing.T) {
	ctx := context.Background()
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	meterProvider := sdkmetric.NewMeterProvider()
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(ctx)
		_ = tracerProvider.Shutdown(ctx)
	})

	var serverTrace trace.SpanContext
	var serverQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serverTrace = trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), propagation.HeaderCarrier(r.Header)))
		serverQuery = r.URL.Query().Get("token")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	transport, err := NewTransport(Config{
		TracerProvider: tracerProvider,
		MeterProvider:  meterProvider,
		Propagator:     propagation.TraceContext{},
	}, http.DefaultTransport)
	if err != nil {
		t.Fatalf("NewTransport() error = %v", err)
	}
	client := &http.Client{Transport: transport}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/items?token=SECRET_CLIENT_QUERY", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("client.Do() error = %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Errorf("response status = %d, want %d", response.StatusCode, http.StatusNoContent)
	}
	if !serverTrace.IsValid() {
		t.Error("server did not receive a valid propagated span context")
	}
	if serverQuery != "SECRET_CLIENT_QUERY" {
		t.Errorf("underlying request query = %q, want original query restored", serverQuery)
	}

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want 1", len(spans))
	}
	if serialized := serializeSpans(spans); strings.Contains(serialized, "SECRET_CLIENT_QUERY") {
		t.Fatalf("client span leaked query value: %s", serialized)
	}
}

func TestClientTransportCloseIdleConnectionsPassesThrough(t *testing.T) {
	ctx := context.Background()
	tracerProvider := sdktrace.NewTracerProvider()
	meterProvider := sdkmetric.NewMeterProvider()
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(ctx)
		_ = tracerProvider.Shutdown(ctx)
	})
	base := &closeCountingTransport{}
	transport, err := NewTransport(Config{
		TracerProvider: tracerProvider,
		MeterProvider:  meterProvider,
		Propagator:     propagation.TraceContext{},
	}, base)
	if err != nil {
		t.Fatal(err)
	}
	closer, ok := transport.(interface{ CloseIdleConnections() })
	if !ok {
		t.Fatal("NewTransport result does not forward CloseIdleConnections")
	}
	closer.CloseIdleConnections()
	if base.closeCalls != 1 {
		t.Fatalf("base CloseIdleConnections calls = %d, want 1", base.closeCalls)
	}
}

type closeCountingTransport struct{ closeCalls int }

func (*closeCountingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("unused")
}
func (t *closeCountingTransport) CloseIdleConnections() { t.closeCalls++ }

func TestConstructorsRequireExplicitDependencies(t *testing.T) {
	if _, err := NewServerMiddleware(Config{}); err == nil {
		t.Fatal("NewServerMiddleware(Config{}) error = nil, want non-nil")
	}
	if _, err := NewTransport(Config{}, nil); err == nil {
		t.Fatal("NewTransport(Config{}, nil) error = nil, want non-nil")
	}
}

func serializeSpans(spans tracetest.SpanStubs) string {
	var out strings.Builder
	for _, span := range spans {
		fmt.Fprintf(&out, "%s %s", span.Name, span.Status.Description)
		for _, attr := range span.Attributes {
			fmt.Fprintf(&out, " %s=%s", attr.Key, attr.Value.String())
		}
		for _, event := range span.Events {
			fmt.Fprintf(&out, " %s", event.Name)
			for _, attr := range event.Attributes {
				fmt.Fprintf(&out, " %s=%s", attr.Key, attr.Value.String())
			}
		}
	}
	return out.String()
}
