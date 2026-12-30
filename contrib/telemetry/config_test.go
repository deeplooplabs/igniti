package telemetry

import (
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

func TestNormalizeConfigDefaultsAndCopiesInputs(t *testing.T) {
	headers := map[string]string{"x-tenant": "example"}
	resourceAttrs := []attribute.KeyValue{attribute.String("team", "platform")}

	got, err := normalizeConfig(Config{
		ServiceName:        "  checkout  ",
		EndpointURL:        " https://collector.example.test:4318 ",
		Headers:            headers,
		ResourceAttributes: resourceAttrs,
	})
	if err != nil {
		t.Fatalf("normalizeConfig() error = %v", err)
	}

	if got.ServiceName != "checkout" {
		t.Errorf("ServiceName = %q, want checkout", got.ServiceName)
	}
	if got.EndpointURL != "https://collector.example.test:4318" {
		t.Errorf("EndpointURL = %q, want trimmed URL", got.EndpointURL)
	}
	if got.MetricInterval != defaultMetricInterval {
		t.Errorf("MetricInterval = %s, want %s", got.MetricInterval, defaultMetricInterval)
	}
	if got.ExportTimeout != defaultExportTimeout {
		t.Errorf("ExportTimeout = %s, want %s", got.ExportTimeout, defaultExportTimeout)
	}

	headers["x-tenant"] = "mutated"
	resourceAttrs[0] = attribute.String("team", "mutated")
	if got.Headers["x-tenant"] != "example" {
		t.Errorf("Headers were not copied: got %q", got.Headers["x-tenant"])
	}
	if value := got.ResourceAttributes[0].Value.AsString(); value != "platform" {
		t.Errorf("ResourceAttributes were not copied: got %q", value)
	}
}

func TestNormalizeConfigRejectsInvalidValues(t *testing.T) {
	valid := Config{ServiceName: "checkout", EndpointURL: "http://localhost:4318"}
	tests := []struct {
		name string
		edit func(*Config)
	}{
		{
			name: "missing service name",
			edit: func(cfg *Config) { cfg.ServiceName = "  " },
		},
		{
			name: "missing endpoint",
			edit: func(cfg *Config) { cfg.EndpointURL = " " },
		},
		{
			name: "unsupported endpoint scheme",
			edit: func(cfg *Config) { cfg.EndpointURL = "ftp://collector.example.test" },
		},
		{
			name: "endpoint credentials",
			edit: func(cfg *Config) { cfg.EndpointURL = "https://user:pass@collector.example.test" },
		},
		{
			name: "endpoint query",
			edit: func(cfg *Config) { cfg.EndpointURL = "https://collector.example.test?token=value" },
		},
		{
			name: "endpoint fragment",
			edit: func(cfg *Config) { cfg.EndpointURL = "https://collector.example.test/#fragment" },
		},
		{
			name: "negative metric interval",
			edit: func(cfg *Config) { cfg.MetricInterval = -time.Second },
		},
		{
			name: "negative export timeout",
			edit: func(cfg *Config) { cfg.ExportTimeout = -time.Second },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.edit(&cfg)
			if _, err := normalizeConfig(cfg); err == nil {
				t.Fatal("normalizeConfig() error = nil, want non-nil")
			}
		})
	}
}
