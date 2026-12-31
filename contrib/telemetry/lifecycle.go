package telemetry

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/deeplooplabs/igniti"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const lifecycleInstrumentationName = "github.com/deeplooplabs/igniti/contrib/telemetry/lifecycle"

// ObserveLifecycle subscribes to the lifecycle topics of em and records an
// application-active span, lifecycle events, and low-cardinality metrics.
//
// Call it before passing em to igniti.Run. The span and active-duration
// histogram cover app.starting through app.closing; they exclude registered
// closers and do not report Run's final aggregate error. Observe Run's return
// value at the call site when the final outcome is needed. Unit event names are
// attached only to spans, not metric attributes; this observer does not claim
// to measure individual Unit durations.
//
// The observer is installed once per Telemetry instance. Keep the providers
// open until Run returns so all admitted lifecycle deliveries can complete.
func (t *Telemetry) ObserveLifecycle(em *igniti.Emitter) error {
	if t == nil {
		return errors.New("telemetry: nil Telemetry")
	}
	if em == nil {
		return errors.New("telemetry: nil Emitter")
	}

	t.lifecycleMu.Lock()
	defer t.lifecycleMu.Unlock()
	if t.lifecycleBound {
		return errors.New("telemetry: lifecycle observer already installed")
	}

	meter := t.meterProvider.Meter(lifecycleInstrumentationName)
	events, err := meter.Int64Counter(
		"igniti.lifecycle.events",
		metric.WithDescription("Igniti lifecycle events observed"),
	)
	if err != nil {
		return err
	}
	activeDuration, err := meter.Float64Histogram(
		"igniti.app.active.duration",
		metric.WithDescription("Duration from app.starting until app.closing"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return err
	}

	observer := &lifecycleObserver{
		tracer:         t.tracerProvider.Tracer(lifecycleInstrumentationName),
		events:         events,
		activeDuration: activeDuration,
	}
	em.AppStarting().Subscribe(observer.appStarting)
	em.UnitUpInvoking().Subscribe(observer.unitUpInvoking)
	em.UnitUpInvoked().Subscribe(observer.unitUpInvoked)
	em.AppDraining().Subscribe(observer.appDraining)
	em.AppStopping().Subscribe(observer.appStopping)
	em.UnitDownInvoking().Subscribe(observer.unitDownInvoking)
	em.UnitDownInvoked().Subscribe(observer.unitDownInvoked)
	em.AppClosing().Subscribe(observer.appClosing)
	t.lifecycleBound = true
	return nil
}

type lifecycleObserver struct {
	mu             sync.Mutex
	tracer         trace.Tracer
	events         metric.Int64Counter
	activeDuration metric.Float64Histogram
	span           trace.Span
	startedAt      time.Time
}

func (o *lifecycleObserver) appStarting(ctx context.Context, event igniti.AppStartingEvent) {
	ctx, span := o.tracer.Start(ctx, "igniti.app.active", trace.WithTimestamp(event.Time))
	o.mu.Lock()
	o.span = span
	o.startedAt = event.Time
	o.mu.Unlock()
	o.recordEvent(ctx, "app.starting", event.Time, "", nil)
}

func (o *lifecycleObserver) unitUpInvoking(ctx context.Context, event igniti.UnitUpInvokingEvent) {
	o.recordEvent(ctx, "unit.up_invoking", event.Time, event.Unit, nil)
}

func (o *lifecycleObserver) unitUpInvoked(ctx context.Context, event igniti.UnitUpInvokedEvent) {
	o.recordEvent(ctx, "unit.up_invoked", event.Time, event.Unit, event.Err)
}

func (o *lifecycleObserver) appDraining(ctx context.Context, event igniti.AppDrainingEvent) {
	o.recordEvent(ctx, "app.draining", event.Time, "", nil)
}

func (o *lifecycleObserver) appStopping(ctx context.Context, event igniti.AppStoppingEvent) {
	o.recordEvent(ctx, "app.stopping", event.Time, "", nil)
}

func (o *lifecycleObserver) unitDownInvoking(ctx context.Context, event igniti.UnitDownInvokingEvent) {
	o.recordEvent(ctx, "unit.down_invoking", event.Time, event.Unit, nil)
}

func (o *lifecycleObserver) unitDownInvoked(ctx context.Context, event igniti.UnitDownInvokedEvent) {
	o.recordEvent(ctx, "unit.down_invoked", event.Time, event.Unit, event.Err)
}

func (o *lifecycleObserver) appClosing(ctx context.Context, event igniti.AppClosingEvent) {
	o.recordEvent(ctx, "app.closing", event.Time, "", nil)
	o.endActiveSpan(ctx, event.Time)
}

func (o *lifecycleObserver) endActiveSpan(ctx context.Context, at time.Time) {
	o.mu.Lock()
	span := o.span
	startedAt := o.startedAt
	o.span = nil
	o.mu.Unlock()
	if span == nil {
		return
	}

	o.activeDuration.Record(ctx, at.Sub(startedAt).Seconds())
	span.End(trace.WithTimestamp(at))
}

func (o *lifecycleObserver) recordEvent(ctx context.Context, name string, at time.Time, unit string, err error) {
	attrs := []attribute.KeyValue{
		attribute.String("event", name),
		attribute.Bool("error", err != nil),
	}
	o.events.Add(ctx, 1, metric.WithAttributes(attrs...))

	o.mu.Lock()
	span := o.span
	o.mu.Unlock()
	if span == nil {
		return
	}
	spanAttrs := []attribute.KeyValue{}
	if unit != "" {
		spanAttrs = append(spanAttrs, attribute.String("unit", unit))
	}
	if err != nil {
		spanAttrs = append(spanAttrs, attribute.Bool("error", true))
	}
	span.AddEvent(name, trace.WithTimestamp(at), trace.WithAttributes(spanAttrs...))
}
