package slog

import (
	"bytes"
	"context"
	stdslog "log/slog"
	"strings"
	"testing"
	"time"

	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/trace"
)

func TestNewHandlerAddsTraceIdentifiersToBaseRecords(t *testing.T) {
	traceID, err := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	if err != nil {
		t.Fatal(err)
	}
	spanID, err := trace.SpanIDFromHex("0102030405060708")
	if err != nil {
		t.Fatal(err)
	}
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanContext)

	var output bytes.Buffer
	loggerProvider := sdklog.NewLoggerProvider()
	t.Cleanup(func() { _ = loggerProvider.Shutdown(context.Background()) })
	handler, err := NewHandler(stdslog.NewTextHandler(&output, nil), loggerProvider)
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}

	stdslog.New(handler).InfoContext(ctx, "request handled")
	got := output.String()
	for _, want := range []string{
		"trace_id=" + traceID.String(),
		"span_id=" + spanID.String(),
		"msg=\"request handled\"",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("base output %q does not contain %q", got, want)
		}
	}
}

func TestAddTraceFieldsDoesNotDuplicateExistingIdentifiers(t *testing.T) {
	traceID, _ := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	spanID, _ := trace.SpanIDFromHex("0102030405060708")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
	}))

	record := stdslog.NewRecord(time.Now(), stdslog.LevelInfo, "existing", 0)
	record.AddAttrs(stdslog.String("trace_id", "provided-trace"), stdslog.String("span_id", "provided-span"))
	got := addTraceFields(ctx, record)
	if got.NumAttrs() != 2 {
		t.Fatalf("record attributes = %d, want 2", got.NumAttrs())
	}

	var traceValue, spanValue string
	got.Attrs(func(attr stdslog.Attr) bool {
		switch attr.Key {
		case "trace_id":
			traceValue = attr.Value.String()
		case "span_id":
			spanValue = attr.Value.String()
		}
		return true
	})
	if traceValue != "provided-trace" || spanValue != "provided-span" {
		t.Errorf("existing IDs changed: trace_id=%q span_id=%q", traceValue, spanValue)
	}
}
