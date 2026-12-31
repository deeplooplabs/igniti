package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
	"github.com/deeplooplabs/igniti/_examples/production/interfaces/consumer"
	"github.com/deeplooplabs/igniti/contrib/config"
	driver "github.com/deeplooplabs/igniti/contrib/messaging/kafka"
)

func TestDefaultConfigStandsAlone(t *testing.T) {
	got, err := config.Load(Default(), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load(Default()): %v", err)
	}
	assertSameConfig(t, got, Default())
}

// 仓库里的 config.yaml 就是 Default() 的文件形态：谁改了一边，这个测试提醒补另一边。
func TestSampleConfigFileMatchesDefaults(t *testing.T) {
	got, err := config.Load(Config{}, config.WithFile("config.yaml"), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load(config.yaml): %v", err)
	}
	assertSameConfig(t, got, Default())
}

func TestConfigFileOverridesDefaultsFieldByField(t *testing.T) {
	path := writeConfig(t, `
http:
  addr: ":8080"
outbox:
  interval: 1s
`)
	got, err := config.Load(Default(), config.WithFile(path), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.HTTP.Addr != ":8080" {
		t.Errorf("http.addr = %q, want :8080", got.HTTP.Addr)
	}
	if got.Outbox.Interval != time.Second {
		t.Errorf("outbox.interval = %s, want 1s", got.Outbox.Interval)
	}
	// 文件里没写的字段保留默认值。
	if got.Outbox.Batch != outbox.DefaultBatch {
		t.Errorf("outbox.batch = %d, want the default %d", got.Outbox.Batch, outbox.DefaultBatch)
	}
	assertSameConfig(t, got.Kafka, Default().Kafka)
}

// kafka 是一张 map：文件里出现的端点条目整体取代默认值里的同名条目，不逐字段合并。
// 所以文件里要改一个端点，就得把它写全。
func TestConfigFileReplacesAKafkaEndpointWhole(t *testing.T) {
	path := writeConfig(t, `
kafka:
  order.created:
    topic: orders-v2
    producer: {}
`)
	got, err := config.Load(Default(), config.WithFile(path), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	created := got.Kafka[order.CreatedEventName]
	want := driver.ProducerConfig{}
	if created.Topic != "orders-v2" || created.Producer == nil || *created.Producer != want || created.Consumer != nil {
		t.Errorf("kafka.order.created = %+v, want only topic orders-v2 and an empty producer block", created)
	}
	// 默认值里的连接配置没有留下来：这个端点现在缺 brokers，启动时会被驱动的配置校验拦下。
	if len(created.Brokers) != 0 {
		t.Errorf("kafka.order.created brokers = %v, want none: the file entry replaced the default one", created.Brokers)
	}
	// 文件里没提到的端点原样保留。
	assertSameConfig(t, got.Kafka[consumer.DeadLetterTopic], Default().Kafka[consumer.DeadLetterTopic])
}

func TestEnvironmentOverridesConfig(t *testing.T) {
	t.Setenv("HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("SHUTDOWN_TIMEOUT", "3s")
	got, err := config.Load(Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.HTTP.Addr != "127.0.0.1:0" {
		t.Errorf("http.addr = %q, want it overridden by HTTP_ADDR", got.HTTP.Addr)
	}
	if got.ShutdownTimeout != 3*time.Second {
		t.Errorf("shutdown_timeout = %s, want it overridden by SHUTDOWN_TIMEOUT", got.ShutdownTimeout)
	}
}

func TestConfigRejectsUnknownKeys(t *testing.T) {
	path := writeConfig(t, "httpp:\n  addr: \":8080\"\n")
	_, err := config.Load(Default(), config.WithFile(path), config.WithoutEnv())
	if err == nil || !strings.Contains(err.Error(), "httpp") {
		t.Errorf("Load error = %v, want it to name the unknown key", err)
	}
}

func writeConfig(t *testing.T, yaml string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func assertSameConfig(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("config mismatch\n got: %+v\nwant: %+v", got, want)
	}
}
