// Package slog provides a slog.Handler that preserves an application handler,
// adds trace identifiers to its records, and also exports records through OTel
// Logs.
package slog

import (
	"context"
	"errors"
	"log/slog"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/trace"
)

// NewHandler returns a handler that writes each enabled record to base and to
// the explicit OTel LoggerProvider. Records sent to base receive trace_id and
// span_id attributes when ctx contains a valid span. The OTel bridge receives
// the original record and context so its LogRecord carries native trace
// correlation.
//
// The handler never changes slog.Default or uses the global OTel provider. A
// nil base or provider is rejected.
func NewHandler(base slog.Handler, provider log.LoggerProvider) (slog.Handler, error) {
	if base == nil {
		return nil, errors.New("telemetry/slog: nil base handler")
	}
	if provider == nil {
		return nil, errors.New("telemetry/slog: nil logger provider")
	}
	bridge := otelslog.NewHandler(
		"github.com/deeplooplabs/igniti/contrib/telemetry/slog",
		otelslog.WithLoggerProvider(provider),
	)
	return handler{base: base, bridge: bridge}, nil
}

type handler struct {
	base   slog.Handler
	bridge slog.Handler
}

func (h handler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level) || h.bridge.Enabled(ctx, level)
}

func (h handler) Handle(ctx context.Context, record slog.Record) error {
	var errs []error
	if h.base.Enabled(ctx, record.Level) {
		if err := h.base.Handle(ctx, addTraceFields(ctx, record)); err != nil {
			errs = append(errs, err)
		}
	}
	if h.bridge.Enabled(ctx, record.Level) {
		if err := h.bridge.Handle(ctx, record); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (h handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return handler{
		base:   h.base.WithAttrs(attrs),
		bridge: h.bridge.WithAttrs(attrs),
	}
}

func (h handler) WithGroup(name string) slog.Handler {
	return handler{
		base:   h.base.WithGroup(name),
		bridge: h.bridge.WithGroup(name),
	}
}

func addTraceFields(ctx context.Context, record slog.Record) slog.Record {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsValid() {
		return record
	}

	var hasTraceID, hasSpanID bool
	record.Attrs(func(attr slog.Attr) bool {
		switch attr.Key {
		case "trace_id":
			hasTraceID = true
		case "span_id":
			hasSpanID = true
		}
		return true
	})

	attrs := make([]slog.Attr, 0, 2)
	if !hasTraceID {
		attrs = append(attrs, slog.String("trace_id", spanContext.TraceID().String()))
	}
	if !hasSpanID {
		attrs = append(attrs, slog.String("span_id", spanContext.SpanID().String()))
	}
	if len(attrs) == 0 {
		return record
	}
	cloned := record.Clone()
	cloned.AddAttrs(attrs...)
	return cloned
}
