package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	webotel "github.com/deeplooplabs/igniti/contrib/web/otel"
)

func TestHTTPHandlerExportsCorrelatedSpanWithoutQueryValue(t *testing.T) {
	ctx := context.Background()
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	meterProvider := sdkmetric.NewMeterProvider()
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(ctx)
		_ = tracerProvider.Shutdown(ctx)
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler, err := newHTTPHandler(logger, webotel.Config{
		TracerProvider: tracerProvider,
		MeterProvider:  meterProvider,
		Propagator:     propagation.TraceContext{},
	})
	if err != nil {
		t.Fatalf("newHTTPHandler() error = %v", err)
	}

	request := httptest.NewRequest(http.MethodGet, "/hello?token=SECRET_QUERY_VALUE", nil)
	request.Header.Set("traceparent", "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	if err := tracerProvider.ForceFlush(ctx); err != nil {
		t.Fatalf("TracerProvider.ForceFlush() error = %v", err)
	}

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.SpanKind != trace.SpanKindServer {
		t.Errorf("span kind = %v, want server", span.SpanKind)
	}
	if got := span.SpanContext.TraceID().String(); got != "0102030405060708090a0b0c0d0e0f10" {
		t.Errorf("trace ID = %q, want incoming trace ID", got)
	}

	var attributes strings.Builder
	for _, attr := range span.Attributes {
		attributes.WriteString(string(attr.Key))
		attributes.WriteString(attr.Value.String())
	}
	if strings.Contains(attributes.String(), "SECRET_QUERY_VALUE") {
		t.Fatalf("server span leaked query value: %s", attributes.String())
	}
}
