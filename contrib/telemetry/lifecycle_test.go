package telemetry

import (
	"context"
	"testing"

	"github.com/deeplooplabs/igniti"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestObserveLifecycleRecordsRunSpanAndMetrics(t *testing.T) {
	ctx := context.Background()
	spanExporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExporter))
	metricReader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
	loggerProvider := sdklog.NewLoggerProvider()
	t.Cleanup(func() {
		_ = loggerProvider.Shutdown(ctx)
		_ = meterProvider.Shutdown(ctx)
		_ = tracerProvider.Shutdown(ctx)
	})

	em := igniti.NewEmitter()
	telemetry := &Telemetry{
		tracerProvider: tracerProvider,
		meterProvider:  meterProvider,
		loggerProvider: loggerProvider,
	}
	if err := telemetry.ObserveLifecycle(em); err != nil {
		t.Fatalf("ObserveLifecycle() error = %v", err)
	}

	unit := igniti.UnitFunc(func(context.Context) error { return nil })
	if err := igniti.Run(ctx, []igniti.Unit{unit}, igniti.WithEmitter(em)); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if err := tracerProvider.ForceFlush(ctx); err != nil {
		t.Fatalf("TracerProvider.ForceFlush() error = %v", err)
	}

	spans := spanExporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("exported spans = %d, want 1", len(spans))
	}
	if spans[0].Name != "igniti.run" {
		t.Errorf("span name = %q, want igniti.run", spans[0].Name)
	}
	if got, want := len(spans[0].Events), 9; got != want {
		t.Errorf("lifecycle span events = %d, want %d", got, want)
	}

	var metrics metricdata.ResourceMetrics
	if err := metricReader.Collect(ctx, &metrics); err != nil {
		t.Fatalf("ManualReader.Collect() error = %v", err)
	}
	var eventCount int64
	var durationCount uint64
	for _, scope := range metrics.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "igniti.lifecycle.events":
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					t.Fatalf("lifecycle event metric data has type %T, want Sum[int64]", m.Data)
				}
				for _, point := range sum.DataPoints {
					eventCount += point.Value
				}
			case "igniti.app.run.duration":
				histogram, ok := m.Data.(metricdata.Histogram[float64])
				if !ok {
					t.Fatalf("run duration metric data has type %T, want Histogram[float64]", m.Data)
				}
				for _, point := range histogram.DataPoints {
					durationCount += point.Count
				}
			}
		}
	}
	if eventCount != 9 {
		t.Errorf("lifecycle event metric count = %d, want 9", eventCount)
	}
	if durationCount != 1 {
		t.Errorf("run duration observations = %d, want 1", durationCount)
	}
}

func TestObserveLifecycleRejectsNilAndDuplicateInstallation(t *testing.T) {
	var nilTelemetry *Telemetry
	if err := nilTelemetry.ObserveLifecycle(igniti.NewEmitter()); err == nil {
		t.Fatal("ObserveLifecycle() on nil Telemetry returned nil error")
	}

	tracerProvider := sdktrace.NewTracerProvider()
	metricReader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
	loggerProvider := sdklog.NewLoggerProvider()
	t.Cleanup(func() {
		_ = loggerProvider.Shutdown(context.Background())
		_ = meterProvider.Shutdown(context.Background())
		_ = tracerProvider.Shutdown(context.Background())
	})
	telemetry := &Telemetry{
		tracerProvider: tracerProvider,
		meterProvider:  meterProvider,
		loggerProvider: loggerProvider,
	}
	em := igniti.NewEmitter()
	if err := telemetry.ObserveLifecycle(em); err != nil {
		t.Fatalf("first ObserveLifecycle() error = %v", err)
	}
	if err := telemetry.ObserveLifecycle(em); err == nil {
		t.Fatal("second ObserveLifecycle() returned nil error")
	}
}
