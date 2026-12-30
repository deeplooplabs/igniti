// Package otel provides explicit OpenTelemetry propagation middleware for Igniti messaging.
package otel

import (
	"context"
	"errors"

	"github.com/deeplooplabs/igniti/contrib/messaging"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "github.com/deeplooplabs/igniti/contrib/messaging/otel"

// Instrumentation builds publish and subscribe middleware from explicit OTel
// interfaces. It never uses global providers or propagators.
type Instrumentation struct {
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

// New creates messaging instrumentation. A nil propagator defaults to the
// W3C TraceContext propagator; baggage is not propagated by default.
func New(provider trace.TracerProvider, propagator propagation.TextMapPropagator) (*Instrumentation, error) {
	if provider == nil {
		return nil, errors.New("messaging/otel: nil tracer provider")
	}
	if propagator == nil {
		propagator = propagation.TraceContext{}
	}
	return &Instrumentation{
		tracer:     provider.Tracer(instrumentationName),
		propagator: propagator,
	}, nil
}

// PublishMiddleware creates one producer span per Publish call and injects its
// trace context into each non-nil message before calling next. Existing headers
// are preserved; a nil Headers map is initialized as needed. Payloads, keys,
// and raw error messages are never recorded.
func (i *Instrumentation) PublishMiddleware() messaging.PublishMiddleware {
	return func(next messaging.PublishFunc) messaging.PublishFunc {
		return func(ctx context.Context, messages ...*messaging.Message) error {
			attrs := destinationAttributes(firstDestination(messages))
			ctx, span := i.tracer.Start(ctx, "messaging.publish",
				trace.WithSpanKind(trace.SpanKindProducer),
				trace.WithAttributes(attrs...),
			)
			defer span.End()

			for _, message := range messages {
				if message != nil {
					i.propagator.Inject(ctx, messageCarrier{message: message})
				}
			}
			err := next(ctx, messages...)
			if err != nil {
				span.SetStatus(codes.Error, "publish failed")
			}
			return err
		}
	}
}

// SubscribeMiddleware extracts trace context from each message and creates a
// consumer span around next. It passes the extracted span context and all
// existing message/context values to the handler. Payloads, keys, and raw error
// messages are never recorded.
func (i *Instrumentation) SubscribeMiddleware() messaging.SubscribeMiddleware {
	return func(next messaging.HandlerFunc) messaging.HandlerFunc {
		return func(ctx context.Context, message *messaging.Message) error {
			if message != nil {
				ctx = i.propagator.Extract(ctx, messageCarrier{message: message})
			}
			ctx, span := i.tracer.Start(ctx, "messaging.process",
				trace.WithSpanKind(trace.SpanKindConsumer),
				trace.WithAttributes(destinationAttributes(messageDestination(message))...),
			)
			defer span.End()

			err := next(ctx, message)
			if err != nil {
				span.SetStatus(codes.Error, "message processing failed")
			}
			return err
		}
	}
}

func firstDestination(messages []*messaging.Message) string {
	for _, message := range messages {
		if message != nil {
			return message.Destination
		}
	}
	return ""
}

func messageDestination(message *messaging.Message) string {
	if message == nil {
		return ""
	}
	return message.Destination
}

func destinationAttributes(destination string) []attribute.KeyValue {
	if destination == "" {
		return nil
	}
	return []attribute.KeyValue{attribute.String("messaging.destination.name", destination)}
}

type messageCarrier struct {
	message *messaging.Message
}

func (c messageCarrier) Get(key string) string {
	return c.message.Header(key)
}

func (c messageCarrier) Set(key, value string) {
	c.message.SetHeader(key, value)
}

func (c messageCarrier) Keys() []string {
	return c.message.Headers.Keys()
}
