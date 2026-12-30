// Package telemetry provides explicitly configured OpenTelemetry providers and
// OTLP/HTTP exporters for Igniti applications.
//
// It does not change OpenTelemetry or slog global state and does not read
// environment variables. Install only the protocol adapters an application uses
// from the nested contrib modules.
package telemetry
