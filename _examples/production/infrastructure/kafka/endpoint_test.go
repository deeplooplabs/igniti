package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	driver "github.com/deeplooplabs/igniti/contrib/messaging/kafka"
	"github.com/deeplooplabs/igniti/ignititest"
)

func TestPlanOrdersEndpointsByLogicalNameAndSharesACluster(t *testing.T) {
	eps := Endpoints{
		"order.created.DLT": {
			Config:   driver.Config{Brokers: []string{"b1:9092", "b2:9092"}},
			Topic:    "orders-dlt-v1",
			Producer: &driver.ProducerConfig{},
			Consumer: &driver.ConsumerConfig{Group: "dlq-inspector"},
		},
		"order.created": {
			Config:   driver.Config{Brokers: []string{"b2:9092", "b1:9092"}}, // 与上面同一组 broker，书写顺序不同
			Topic:    "orders-v1",
			Producer: &driver.ProducerConfig{},
			Consumer: &driver.ConsumerConfig{Group: "order-worker"},
		},
	}
	endpoints, clusters, err := plan(eps)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}

	// 遍历顺序由逻辑名决定，与 map 的书写顺序无关。
	want := [][2]string{{"order.created", "orders-v1"}, {"order.created.DLT", "orders-dlt-v1"}}
	if len(endpoints) != len(want) {
		t.Fatalf("plan returned %d endpoints, want %d", len(endpoints), len(want))
	}
	for i, w := range want {
		if e := endpoints[i]; e.mapping.Logical() != w[0] || e.mapping.Physical() != w[1] {
			t.Errorf("endpoints[%d] = %s → %s, want %s → %s", i, e.mapping.Logical(), e.mapping.Physical(), w[0], w[1])
		}
	}

	// brokers 相同的端点共享一个集群连接：只建一份。
	if len(clusters) != 1 {
		t.Fatalf("plan returned %d clusters, want 1", len(clusters))
	}
	if endpoints[0].cluster != endpoints[1].cluster {
		t.Error("endpoints on the same brokers do not share a cluster")
	}

	// 端点级的 topic 填进驱动配置：producer / consumer 块里不必重复写。
	e := endpoints[0]
	if got := e.producerConfig().Topic; got != "orders-v1" {
		t.Errorf("producer topic = %q, want %q", got, "orders-v1")
	}
	if got := e.consumerConfig(); got.Topic != "orders-v1" || got.Group != "order-worker" {
		t.Errorf("consumer config = %+v, want topic orders-v1 and group order-worker", got)
	}
}

func TestPlanSeparatesClustersInOrderOfFirstReference(t *testing.T) {
	eps := Endpoints{
		"b": {Config: driver.Config{Brokers: []string{"a:9092"}}, Topic: "b-v1", Consumer: &driver.ConsumerConfig{Group: "g"}},
		"c": {Config: driver.Config{Brokers: []string{"c:9092"}}, Topic: "c-v1", Producer: &driver.ProducerConfig{}},
		"a": {Config: driver.Config{Brokers: []string{"a:9092"}}, Topic: "a-v1", Producer: &driver.ProducerConfig{}},
	}
	endpoints, clusters, err := plan(eps)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(clusters) != 2 {
		t.Fatalf("plan returned %d clusters, want 2", len(clusters))
	}
	// a 与 b 同集群、c 另一个：集群按逻辑名排序后首次被引用的顺序排列。
	if got := clusters[0].cfg.Brokers; len(got) != 1 || got[0] != "a:9092" {
		t.Errorf("clusters[0] brokers = %v, want [a:9092]", got)
	}
	if endpoints[0].cluster != clusters[0] || endpoints[1].cluster != clusters[0] || endpoints[2].cluster != clusters[1] {
		t.Error("endpoints are not attached to the cluster their brokers name")
	}

	// broker 列表的重复与顺序不构成另一个集群。
	if clusterKey([]string{"b", "a", "a"}) != clusterKey([]string{"a", "b"}) {
		t.Error("broker order and duplicates should not change the cluster key")
	}
}

func TestPlanRejectsConnectionConfigDifferingWithinACluster(t *testing.T) {
	eps := Endpoints{
		"order.created": {
			Config:   driver.Config{Brokers: []string{"b1:9092"}, ClientID: "order-service"},
			Topic:    "orders-v1",
			Producer: &driver.ProducerConfig{},
		},
		"order.created.DLT": {
			Config:   driver.Config{Brokers: []string{"b1:9092"}, ClientID: "order-service", DialTimeout: time.Second},
			Topic:    "orders-dlt-v1",
			Producer: &driver.ProducerConfig{},
		},
	}
	_, _, err := plan(eps)
	if err == nil {
		t.Fatal("plan succeeded with endpoints on one cluster configured differently, want error")
	}
	for _, want := range []string{"kafka.order.created.DLT:", "connection config differs"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

func TestPlanRejectsInvalidEndpoints(t *testing.T) {
	brokers := []string{"b1:9092"}
	tests := []struct {
		name    string
		eps     Endpoints
		wantErr string
	}{
		{"no endpoints", Endpoints{}, "kafka: at least one endpoint is required"},
		{"missing topic", Endpoints{"order.created": {Producer: &driver.ProducerConfig{}}}, "kafka.order.created: topic is required"},
		{
			"neither producer nor consumer",
			Endpoints{"order.created": {Config: driver.Config{Brokers: brokers}, Topic: "orders-v1"}},
			"kafka.order.created: producer or consumer must be set",
		},
		{
			"producer topic differs from the endpoint topic",
			Endpoints{"order.created": {Topic: "orders-v1", Producer: &driver.ProducerConfig{Topic: "other"}}},
			`kafka.order.created: producer.topic "other" does not match topic "orders-v1"`,
		},
		{
			"consumer topic differs from the endpoint topic",
			Endpoints{"order.created": {Topic: "orders-v1", Consumer: &driver.ConsumerConfig{Topic: "other"}}},
			`kafka.order.created: consumer.topic "other" does not match topic "orders-v1"`,
		},
		{
			"several invalid endpoints: reports the first by logical name",
			Endpoints{
				"b": {Topic: "b-v1", Producer: &driver.ProducerConfig{}},
				"a": {Config: driver.Config{Brokers: brokers}, Topic: "a-v1"},
			},
			"kafka.a: producer or consumer must be set",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := plan(tt.eps)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("plan error = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

// Open 在建连接之前先过端点校验与驱动的配置校验：配置错误不需要连上集群就能发现。
func TestOpenRejectsBadConfigWithoutConnecting(t *testing.T) {
	_, cleanup, err := Open(context.Background(), Endpoints{
		"order.created": {Topic: "orders-v1", Producer: &driver.ProducerConfig{}}, // 没写 brokers
	}, ignititest.Logger(t))
	if cleanup != nil {
		t.Error("Open returned a cleanup on failure, want nil")
	}
	if !errors.Is(err, driver.ErrNoBrokers) {
		t.Errorf("Open error = %v, want it to wrap driver.ErrNoBrokers", err)
	}
}
