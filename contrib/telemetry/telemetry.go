package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const (
	defaultMetricInterval = 30 * time.Second
	defaultExportTimeout  = 10 * time.Second
)

// Config explicitly configures the OTel providers and OTLP/HTTP exporters.
//
// EndpointURL is required and must be an http or https URL. Using http is an
// explicit opt-in to an unencrypted connection. No exporter environment
// variables are read. ServiceName is required; the remaining resource fields
// are optional.
//
// A nil Sampler uses ParentBased(AlwaysSample). MetricInterval and
// ExportTimeout use their documented defaults when zero and reject negative
// values.
type Config struct {
	ServiceName           string
	ServiceVersion        string
	DeploymentEnvironment string
	ServiceInstanceID     string
	ResourceAttributes    []attribute.KeyValue

	EndpointURL    string
	Headers        map[string]string
	ExportTimeout  time.Duration
	MetricInterval time.Duration
	Sampler        sdktrace.Sampler
}

// Telemetry owns one trace, metric, and log provider and their exporters.
// Construct it explicitly, pass its providers to the desired instrumentation
// modules, and call Close after the application has stopped.
type Telemetry struct {
	tracerProvider *sdktrace.TracerProvider
	meterProvider  *sdkmetric.MeterProvider
	loggerProvider *sdklog.LoggerProvider
	propagator     propagation.TextMapPropagator

	closeMu   sync.Mutex
	closing   bool
	closed    bool
	closeDone chan struct{}
	closeErr  error

	lifecycleMu    sync.Mutex
	lifecycleBound bool
}

// New builds providers with a static Resource and OTLP/HTTP exporters.
//
// It does not install global providers or propagators and does not perform
// environment-based resource detection. If construction of a later exporter
// fails, exporters created earlier are shut down with ctx and both the
// construction and cleanup errors are returned.
func New(ctx context.Context, cfg Config) (*Telemetry, error) {
	if ctx == nil {
		return nil, errors.New("telemetry: nil context")
	}
	resolved, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}

	attrs := make([]attribute.KeyValue, 0, len(resolved.ResourceAttributes)+4)
	attrs = append(attrs, resolved.ResourceAttributes...)
	attrs = append(attrs, attribute.String("service.name", resolved.ServiceName))
	if resolved.ServiceVersion != "" {
		attrs = append(attrs, attribute.String("service.version", resolved.ServiceVersion))
	}
	if resolved.DeploymentEnvironment != "" {
		attrs = append(attrs, attribute.String("deployment.environment.name", resolved.DeploymentEnvironment))
	}
	if resolved.ServiceInstanceID != "" {
		attrs = append(attrs, attribute.String("service.instance.id", resolved.ServiceInstanceID))
	}
	res := resource.NewWithAttributes("", attrs...)

	traceExporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(resolved.EndpointURL),
		otlptracehttp.WithHeaders(resolved.Headers),
		otlptracehttp.WithTimeout(resolved.ExportTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: create OTLP trace exporter: %w", err)
	}

	metricExporter, err := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithEndpointURL(resolved.EndpointURL),
		otlpmetrichttp.WithHeaders(resolved.Headers),
		otlpmetrichttp.WithTimeout(resolved.ExportTimeout),
	)
	if err != nil {
		cleanupErr := traceExporter.Shutdown(ctx)
		return nil, errors.Join(
			fmt.Errorf("telemetry: create OTLP metric exporter: %w", err),
			wrapCleanup("trace exporter", cleanupErr),
		)
	}

	logExporter, err := otlploghttp.New(ctx,
		otlploghttp.WithEndpointURL(resolved.EndpointURL),
		otlploghttp.WithHeaders(resolved.Headers),
		otlploghttp.WithTimeout(resolved.ExportTimeout),
	)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("telemetry: create OTLP log exporter: %w", err),
			wrapCleanup("metric exporter", metricExporter.Shutdown(ctx)),
			wrapCleanup("trace exporter", traceExporter.Shutdown(ctx)),
		)
	}

	sampler := resolved.Sampler
	if sampler == nil {
		sampler = sdktrace.ParentBased(sdktrace.AlwaysSample())
	}
	tracerProvider := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
		sdktrace.WithBatcher(traceExporter,
			sdktrace.WithExportTimeout(resolved.ExportTimeout),
		),
	)
	meterProvider := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter,
			sdkmetric.WithInterval(resolved.MetricInterval),
			sdkmetric.WithTimeout(resolved.ExportTimeout),
		)),
	)
	loggerProvider := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logExporter)),
	)

	return &Telemetry{
		tracerProvider: tracerProvider,
		meterProvider:  meterProvider,
		loggerProvider: loggerProvider,
		propagator:     propagation.TraceContext{},
		closeDone:      make(chan struct{}),
	}, nil
}

func normalizeConfig(cfg Config) (Config, error) {
	cfg.ServiceName = strings.TrimSpace(cfg.ServiceName)
	if cfg.ServiceName == "" {
		return Config{}, errors.New("telemetry: ServiceName is required")
	}

	cfg.EndpointURL = strings.TrimSpace(cfg.EndpointURL)
	if cfg.EndpointURL == "" {
		return Config{}, errors.New("telemetry: EndpointURL is required")
	}
	endpoint, err := url.Parse(cfg.EndpointURL)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return Config{}, fmt.Errorf("telemetry: EndpointURL must be an http or https URL without user info, query, or fragment: %q", cfg.EndpointURL)
	}

	if cfg.MetricInterval == 0 {
		cfg.MetricInterval = defaultMetricInterval
	}
	if cfg.MetricInterval < 0 {
		return Config{}, fmt.Errorf("telemetry: MetricInterval must not be negative, got %s", cfg.MetricInterval)
	}
	if cfg.ExportTimeout == 0 {
		cfg.ExportTimeout = defaultExportTimeout
	}
	if cfg.ExportTimeout < 0 {
		return Config{}, fmt.Errorf("telemetry: ExportTimeout must not be negative, got %s", cfg.ExportTimeout)
	}
	cfg.Headers = cloneHeaders(cfg.Headers)
	cfg.ResourceAttributes = append([]attribute.KeyValue(nil), cfg.ResourceAttributes...)
	return cfg, nil
}

func cloneHeaders(headers map[string]string) map[string]string {
	if headers == nil {
		return map[string]string{}
	}
	clone := make(map[string]string, len(headers))
	for key, value := range headers {
		clone[key] = value
	}
	return clone
}

func wrapCleanup(name string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("telemetry: clean up %s: %w", name, err)
}

// TracerProvider returns this instance's provider. It never uses the global
// OpenTelemetry provider.
func (t *Telemetry) TracerProvider() trace.TracerProvider {
	if t == nil {
		return nil
	}
	return t.tracerProvider
}

// MeterProvider returns this instance's provider. It never uses the global
// OpenTelemetry provider.
func (t *Telemetry) MeterProvider() metric.MeterProvider {
	if t == nil {
		return nil
	}
	return t.meterProvider
}

// LoggerProvider returns this instance's OTel Logs provider. It never uses the
// global OpenTelemetry provider.
func (t *Telemetry) LoggerProvider() log.LoggerProvider {
	if t == nil {
		return nil
	}
	return t.loggerProvider
}

// Propagator returns the W3C TraceContext propagator. Baggage is intentionally
// not propagated by default.
func (t *Telemetry) Propagator() propagation.TextMapPropagator {
	if t == nil {
		return nil
	}
	return t.propagator
}

// Close flushes and shuts down all providers using the same caller-supplied
// budget. It is safe to call concurrently or repeatedly; the first call owns
// the actual shutdown and its result is returned to later callers.
//
// To ensure the final app.stopped lifecycle event is exported, call Close after
// igniti.Run returns instead of registering Telemetry as a Run closer. Run
// publishes app.stopped after all registered closers have finished.
func (t *Telemetry) Close(ctx context.Context) error {
	if t == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("telemetry: nil close context")
	}

	t.closeMu.Lock()
	if t.closed {
		err := t.closeErr
		t.closeMu.Unlock()
		return err
	}
	if t.closing {
		done := t.closeDone
		t.closeMu.Unlock()
		select {
		case <-done:
			t.closeMu.Lock()
			err := t.closeErr
			t.closeMu.Unlock()
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	t.closing = true
	t.closeMu.Unlock()

	var errs []error
	if err := t.loggerProvider.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("telemetry: shut down log provider: %w", err))
	}
	if err := t.meterProvider.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("telemetry: shut down metric provider: %w", err))
	}
	if err := t.tracerProvider.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("telemetry: shut down trace provider: %w", err))
	}
	closeErr := errors.Join(errs...)

	t.closeMu.Lock()
	t.closeErr = closeErr
	t.closed = true
	close(t.closeDone)
	t.closeMu.Unlock()
	return closeErr
}
