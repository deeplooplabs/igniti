package otel

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/deeplooplabs/igniti/contrib/messaging"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestPublishAndSubscribeMiddlewarePropagateTraceContext(t *testing.T) {
	ctx := context.Background()
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { _ = provider.Shutdown(ctx) })

	instrumentation, err := New(provider, nil)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	messages := []*messaging.Message{
		{
			Key:         "SECRET_KEY",
			Payload:     []byte("SECRET_PAYLOAD"),
			Headers:     messaging.Headers{"x-app": "preserve-me"},
			Destination: "orders.created",
		},
		{
			Key:         "SECRET_KEY_2",
			Payload:     []byte("SECRET_PAYLOAD_2"),
			Destination: "orders.created",
		},
	}
	var producerSpan trace.SpanContext
	publishErr := errors.New("SECRET_PUBLISH_ERROR")
	publish := instrumentation.PublishMiddleware()(func(gotCtx context.Context, gotMessages ...*messaging.Message) error {
		producerSpan = trace.SpanFromContext(gotCtx).SpanContext()
		if !producerSpan.IsValid() {
			t.Error("publish context has no valid producer span")
		}
		if len(gotMessages) != len(messages) || gotMessages[0] != messages[0] || gotMessages[1] != messages[1] {
			t.Errorf("publish middleware changed messages: %#v", gotMessages)
		}
		return publishErr
	})
	if got := publish(ctx, messages...); got != publishErr {
		t.Fatalf("PublishMiddleware() error = %v, want original %v", got, publishErr)
	}
	if messages[0].Header("x-app") != "preserve-me" {
		t.Errorf("existing message header = %q, want preserve-me", messages[0].Header("x-app"))
	}
	for i, message := range messages {
		if got := message.Header("traceparent"); got == "" {
			t.Errorf("message %d has no injected traceparent", i)
		}
	}

	type contextKey struct{}
	consumerBase := context.WithValue(ctx, contextKey{}, "kept")
	var consumerSpan trace.SpanContext
	processErr := errors.New("SECRET_HANDLER_ERROR")
	subscribe := instrumentation.SubscribeMiddleware()(func(gotCtx context.Context, gotMessage *messaging.Message) error {
		consumerSpan = trace.SpanFromContext(gotCtx).SpanContext()
		if gotMessage != messages[0] {
			t.Errorf("subscribe middleware changed message: %p, want %p", gotMessage, messages[0])
		}
		if got := gotCtx.Value(contextKey{}); got != "kept" {
			t.Errorf("subscribe context value = %v, want kept", got)
		}
		return processErr
	})
	if got := subscribe(consumerBase, messages[0]); got != processErr {
		t.Fatalf("SubscribeMiddleware() error = %v, want original %v", got, processErr)
	}
	if !consumerSpan.IsValid() || consumerSpan.TraceID() != producerSpan.TraceID() || consumerSpan.SpanID() == producerSpan.SpanID() {
		t.Errorf("consumer span %v does not continue producer trace %v", consumerSpan, producerSpan)
	}

	spans := exporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("exported spans = %d, want 2", len(spans))
	}
	var producerStub, consumerStub *tracetest.SpanStub
	for i := range spans {
		switch spans[i].Name {
		case "messaging.publish":
			producerStub = &spans[i]
		case "messaging.process":
			consumerStub = &spans[i]
		}
	}
	if producerStub == nil || consumerStub == nil {
		t.Fatalf("unexpected span names: %+v", spans)
	}
	if producerStub.SpanKind != trace.SpanKindProducer || producerStub.Status.Code != codes.Error || producerStub.Status.Description != "publish failed" {
		t.Errorf("producer span = %+v, want producer kind and generic error status", producerStub)
	}
	if consumerStub.SpanKind != trace.SpanKindConsumer || consumerStub.Status.Code != codes.Error || consumerStub.Status.Description != "message processing failed" {
		t.Errorf("consumer span = %+v, want consumer kind and generic error status", consumerStub)
	}
	if consumerStub.Parent.SpanID() != producerStub.SpanContext.SpanID() || consumerStub.SpanContext.TraceID() != producerStub.SpanContext.TraceID() {
		t.Errorf("consumer parent %v does not match producer span %v", consumerStub.Parent, producerStub.SpanContext)
	}

	var serialized strings.Builder
	for _, span := range spans {
		serialized.WriteString(span.Name)
		serialized.WriteString(span.Status.Description)
		for _, attr := range span.Attributes {
			serialized.WriteString(string(attr.Key))
			serialized.WriteString(attr.Value.String())
		}
		for _, event := range span.Events {
			serialized.WriteString(event.Name)
			for _, attr := range event.Attributes {
				serialized.WriteString(string(attr.Key))
				serialized.WriteString(attr.Value.String())
			}
		}
	}
	for _, sensitive := range []string{
		"SECRET_KEY", "SECRET_KEY_2", "SECRET_PAYLOAD", "SECRET_PAYLOAD_2",
		publishErr.Error(), processErr.Error(),
	} {
		if strings.Contains(serialized.String(), sensitive) {
			t.Errorf("span data leaked sensitive value %q: %s", sensitive, serialized.String())
		}
	}
}

func TestNewRejectsNilProvider(t *testing.T) {
	if _, err := New(nil, nil); err == nil {
		t.Fatal("New(nil, nil) error = nil, want non-nil")
	}
}
