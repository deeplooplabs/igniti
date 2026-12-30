// Package otel provides explicitly configured OpenTelemetry instrumentation for gRPC.
package otel

import (
	"errors"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
)

// Config carries only explicit OTel interfaces. All three are required to
// prevent accidental fallback to process-global providers or propagators.
type Config struct {
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Propagator     propagation.TextMapPropagator
}

// NewServerOption creates a gRPC server option with the OTel stats handler.
// Install it when constructing the server, before registering services.
func NewServerOption(cfg Config) (grpc.ServerOption, error) {
	opts, err := options(cfg)
	if err != nil {
		return nil, err
	}
	return grpc.StatsHandler(otelgrpc.NewServerHandler(opts...)), nil
}

// NewDialOption creates a gRPC client dial option with the OTel stats handler.
func NewDialOption(cfg Config) (grpc.DialOption, error) {
	opts, err := options(cfg)
	if err != nil {
		return nil, err
	}
	return grpc.WithStatsHandler(otelgrpc.NewClientHandler(opts...)), nil
}

func options(cfg Config) ([]otelgrpc.Option, error) {
	if cfg.TracerProvider == nil {
		return nil, errors.New("grpc/otel: nil tracer provider")
	}
	if cfg.MeterProvider == nil {
		return nil, errors.New("grpc/otel: nil meter provider")
	}
	if cfg.Propagator == nil {
		return nil, errors.New("grpc/otel: nil propagator")
	}
	return []otelgrpc.Option{
		otelgrpc.WithTracerProvider(cfg.TracerProvider),
		otelgrpc.WithMeterProvider(cfg.MeterProvider),
		otelgrpc.WithPropagators(cfg.Propagator),
	}, nil
}
