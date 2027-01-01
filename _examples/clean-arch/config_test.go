package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/domain/order"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/consumer"
	"github.com/deeplooplabs/orbit/contrib/config"
	driver "github.com/deeplooplabs/orbit/contrib/messaging/kafka"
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
orbit:
  server:
    http:
      addr: ":8080"
outbox:
  interval: 1s
`)
	got, err := config.Load(Default(), config.WithFile(path), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.Orbit.Server.HTTP.Addr != ":8080" {
		t.Errorf("orbit.server.http.addr = %q, want :8080", got.Orbit.Server.HTTP.Addr)
	}
	if got.Outbox.Interval != time.Second {
		t.Errorf("outbox.interval = %s, want 1s", got.Outbox.Interval)
	}
	// 文件里没写的字段保留默认值：同一节里的中间件链、另一个段里的批大小。
	assertSameConfig(t, got.Orbit.Server.HTTP.Middlewares, Default().Orbit.Server.HTTP.Middlewares)
	if got.Outbox.Batch != outbox.DefaultBatch {
		t.Errorf("outbox.batch = %d, want the default %d", got.Outbox.Batch, outbox.DefaultBatch)
	}
	assertSameConfig(t, got.Orbit.Messaging.Kafka, Default().Orbit.Messaging.Kafka)
}

// orbit.messaging.kafka 是一张 map：文件里出现的端点条目整体取代默认值里的同名条目，不逐字段合并。
// 所以文件里要改一个端点，就得把它写全——只改 topic 而漏掉 consumer 块，这条订阅连同它的
// 重试、并发、死信去向就一起没了。
func TestConfigFileReplacesAKafkaEndpointWhole(t *testing.T) {
	path := writeConfig(t, `
orbit:
  messaging:
    kafka:
      order.created:
        topic: orders-v2
        producer: {}
`)
	got, err := config.Load(Default(), config.WithFile(path), config.WithoutEnv())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	created := got.Orbit.Messaging.Kafka[order.CreatedEventName]
	want := driver.ProducerConfig{}
	if created.Topic != "orders-v2" || created.Producer == nil || *created.Producer != want || created.Consumer != nil {
		t.Errorf("kafka.order.created = %+v, want only topic orders-v2 and an empty producer block", created)
	}
	// 默认值里的连接配置没有留下来：这个端点现在缺 brokers，启用 starter 时会被配置校验拦下。
	if len(created.Brokers) != 0 {
		t.Errorf("kafka.order.created brokers = %v, want none: the file entry replaced the default one", created.Brokers)
	}
	// 文件里没提到的端点原样保留。
	assertSameConfig(t, got.Orbit.Messaging.Kafka[consumer.DeadLetterTopic], Default().Orbit.Messaging.Kafka[consumer.DeadLetterTopic])
}

// 只有带 env tag 的键能被环境变量直接覆盖。orbit 段里能被覆盖的只有 HTTP 监听地址；
// 关停预算、库名与 Kafka 端点都只能经配置文件改。
func TestEnvironmentOverridesConfig(t *testing.T) {
	t.Setenv("ORBIT_SERVER_HTTP_ADDR", "127.0.0.1:0")
	got, err := config.Load(Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.Orbit.Server.HTTP.Addr != "127.0.0.1:0" {
		t.Errorf("orbit.server.http.addr = %q, want it overridden by ORBIT_SERVER_HTTP_ADDR", got.Orbit.Server.HTTP.Addr)
	}
}

func TestConfigRejectsUnknownKeys(t *testing.T) {
	tests := []struct {
		name string
		yaml string
		want string
	}{
		{"a typo", "httpp:\n  addr: \":8080\"\n", "httpp"},
		// 配置段各就各位之后，留在旧位置的键不会被静默忽略。
		{"a key left at its old place", "shutdown_timeout: 20s\n", "shutdown_timeout"},
		{"a section moved under orbit", "http:\n  addr: \":8080\"\n", "http"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeConfig(t, tt.yaml)
			_, err := config.Load(Default(), config.WithFile(path), config.WithoutEnv())
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Load error = %v, want it to name the unknown key %q", err, tt.want)
			}
		})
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
