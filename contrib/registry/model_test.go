package registry

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestProtocolConstants(t *testing.T) {
	if ProtocolHTTP != "http" || ProtocolHTTPS != "https" || ProtocolGRPC != "grpc" {
		t.Fatalf("unexpected protocol constants: %q %q %q", ProtocolHTTP, ProtocolHTTPS, ProtocolGRPC)
	}
}

func TestStatusValues(t *testing.T) {
	// 顺序即语义：Unknown 为零值。
	if StatusUnknown != 0 || StatusPassing != 1 || StatusWarning != 2 || StatusCritical != 3 {
		t.Fatalf("unexpected status values: %d %d %d %d",
			StatusUnknown, StatusPassing, StatusWarning, StatusCritical)
	}
}

// TestStatusString 锁定 String 的小写字符串形式。
func TestStatusString(t *testing.T) {
	cases := map[Status]string{
		StatusUnknown:  "unknown",
		StatusPassing:  "passing",
		StatusWarning:  "warning",
		StatusCritical: "critical",
	}
	for s, want := range cases {
		if got := s.String(); got != want {
			t.Fatalf("Status(%d).String() = %q, want %q", int(s), got, want)
		}
	}
	// 越界值不 panic，返回带数值的形式便于定位。
	if got := Status(42).String(); got != "status(42)" {
		t.Fatalf("out-of-range String = %q, want %q", got, "status(42)")
	}
}

// TestStatusStringNegative 锁定负数枚举值：statusNames 负下标会直接
// runtime panic——必须与超上界一样回落到 "status(N)" 形式。
func TestStatusStringNegative(t *testing.T) {
	if got := Status(-1).String(); got != "status(-1)" {
		t.Fatalf("Status(-1).String() = %q, want %q", got, "status(-1)")
	}
	// MarshalJSON 同走 String：越界值序列化为字符串，而非 panic。
	b, err := json.Marshal(Status(-1))
	if err != nil {
		t.Fatalf("Marshal(Status(-1)) error = %v", err)
	}
	if string(b) != `"status(-1)"` {
		t.Fatalf("Marshal(Status(-1)) = %s, want %q", b, `"status(-1)"`)
	}
	if got := Status(999).String(); got != "status(999)" {
		t.Fatalf("Status(999).String() = %q, want %q", got, "status(999)")
	}
}

// statusHolder 模拟 Instance 内嵌 Status 字段的 JSON 序列化形态。
type statusHolder struct {
	Status Status `json:"status"`
}

// TestStatusMarshalJSON 锁定 Status 的小写字符串序列化。
func TestStatusMarshalJSON(t *testing.T) {
	for s, want := range map[Status]string{
		StatusUnknown:  `"unknown"`,
		StatusPassing:  `"passing"`,
		StatusWarning:  `"warning"`,
		StatusCritical: `"critical"`,
	} {
		got, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Fatalf("MarshalJSON(Status(%d)) = %s, want %s", int(s), got, want)
		}
	}
	// 嵌在结构体里时 status 字段为字符串形态。
	data, err := json.Marshal(statusHolder{Status: StatusPassing})
	if err != nil {
		t.Fatal(err)
	}
	var round statusHolder
	if err := json.Unmarshal(data, &round); err != nil {
		t.Fatal(err)
	}
	if round.Status != StatusPassing {
		t.Fatalf("struct round-trip status = %d, want StatusPassing", round.Status)
	}
}

// TestStatusUnmarshalJSON：UnmarshalJSON 同时接受小写字符串（本版本
// MarshalJSON 输出）与 JSON 数字（历史形态），保证同版本 JSON 往返可用
// 且不破坏按数字编码的旧消费方。
func TestStatusUnmarshalJSON(t *testing.T) {
	for in, want := range map[string]Status{
		`"unknown"`:  StatusUnknown,
		`"passing"`:  StatusPassing,
		`"warning"`:  StatusWarning,
		`"critical"`: StatusCritical,
		// 数字形态：向后兼容。
		`0`: StatusUnknown,
		`1`: StatusPassing,
		`2`: StatusWarning,
		`3`: StatusCritical,
	} {
		var s Status
		if err := json.Unmarshal([]byte(in), &s); err != nil {
			t.Fatalf("Unmarshal(%s) error = %v", in, err)
		}
		if s != want {
			t.Fatalf("Unmarshal(%s) = %d, want %d", in, s, want)
		}
	}
	// 非法形态报错：未知字符串、大小写敏感、越界数字、非 number/string。
	for _, bad := range []string{`"bogus"`, `"PASSING"`, `42`, `-1`, `1.5`, `[1]`, `true`} {
		var s Status
		if err := json.Unmarshal([]byte(bad), &s); err == nil {
			t.Fatalf("Unmarshal(%s) = nil error, want error", bad)
		}
	}
	// JSON null 按惯例为 no-op。
	var s Status
	if err := json.Unmarshal([]byte(`null`), &s); err != nil || s != StatusUnknown {
		t.Fatalf("Unmarshal(null) = %d, %v", s, err)
	}
}

// TestStatusJSONRoundTrip：marshal 再 unmarshal 必须还原原值。
func TestStatusJSONRoundTrip(t *testing.T) {
	for _, s := range []Status{StatusUnknown, StatusPassing, StatusWarning, StatusCritical} {
		data, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		var back Status
		if err := json.Unmarshal(data, &back); err != nil {
			t.Fatalf("round-trip unmarshal %s: %v", data, err)
		}
		if back != s {
			t.Fatalf("round-trip Status(%d) became %d", s, back)
		}
	}
}

// TestMatchFilterSemantics 直接锁定导出的 MatchFilter 匹配语义：这是
// Resolver 读路径/订阅路径与各后端消费方共用的唯一实现。
func TestMatchFilterSemantics(t *testing.T) {
	base := passing("svc", "i1",
		Endpoint{Protocol: ProtocolHTTP, Addr: "10.0.0.1:8080"},
		Endpoint{Protocol: ProtocolGRPC, Addr: "10.0.0.1:9090"},
	)
	critical := base
	critical.Status = StatusCritical
	unknown := base
	unknown.ID = "unknown"
	unknown.Status = StatusUnknown

	cases := []struct {
		name string
		f    Filter
		i    Instance
		want bool
	}{
		{"zero filter keeps passing", Filter{}, base, true},
		{"zero filter drops critical", Filter{}, critical, false},
		{"zero filter drops unknown status", Filter{}, unknown, false},
		{"include unhealthy keeps critical", Filter{IncludeUnhealthy: true}, critical, true},
		{"include unhealthy keeps unknown", Filter{IncludeUnhealthy: true}, unknown, true},
		{"protocol match", Filter{Protocol: ProtocolGRPC}, base, true},
		{"protocol mismatch", Filter{Protocol: ProtocolHTTPS}, base, false},
		{"combined protocol and health", Filter{Protocol: ProtocolGRPC}, critical, false},
		{"protocol on endpoint-less instance", Filter{Protocol: ProtocolHTTP}, Instance{ID: "x", Status: StatusPassing}, false},
	}
	for _, c := range cases {
		if got := MatchFilter(c.f, c.i); got != c.want {
			t.Fatalf("%s: MatchFilter = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestEndpointOf 锁定协议取端点语义：稳定顺序第一条匹配；protocol 空
// 取 Endpoints[0]；无匹配返回 ErrNoInstance。
func TestEndpointOf(t *testing.T) {
	inst := passing("svc", "i1",
		Endpoint{Protocol: ProtocolHTTP, Addr: "10.0.0.1:8080"},
		Endpoint{Protocol: ProtocolGRPC, Addr: "10.0.0.1:9090"},
		Endpoint{Protocol: ProtocolHTTP, Addr: "10.0.0.1:8081"},
	)
	inst.Addr = "10.0.0.1:7000" // 主端点

	// 协议匹配：稳定顺序第一条。
	ep, err := EndpointOf(inst, ProtocolHTTP)
	if err != nil {
		t.Fatal(err)
	}
	if ep.Addr != "10.0.0.1:8080" {
		t.Fatalf("want first http endpoint, got %q", ep.Addr)
	}
	ep, err = EndpointOf(inst, ProtocolGRPC)
	if err != nil {
		t.Fatal(err)
	}
	if ep.Addr != "10.0.0.1:9090" {
		t.Fatalf("want grpc endpoint, got %q", ep.Addr)
	}

	// protocol 空：取 Endpoints[0]。
	ep, err = EndpointOf(inst, "")
	if err != nil {
		t.Fatal(err)
	}
	if ep.Addr != "10.0.0.1:8080" {
		t.Fatalf("want Endpoints[0], got %q", ep.Addr)
	}

	// 无匹配 / 无 Endpoint：ErrNoInstance。
	if _, err := EndpointOf(inst, ProtocolHTTPS); !errors.Is(err, ErrNoInstance) {
		t.Fatalf("no match: want ErrNoInstance, got %v", err)
	}
}

// TestEndpointOfNoAddrFallback 锁定裁定 A：Endpoints 无匹配协议（或未挂
// 端点）时**不回退** Instance.Addr——即便主端点非空也返回 ErrNoInstance。
// 主端点能否充当某协议的端点由调用方显式决定。
func TestEndpointOfNoAddrFallback(t *testing.T) {
	addrOnly := Instance{ID: "i1", Name: "svc", Addr: "10.0.0.1:7000", Status: StatusPassing}
	if _, err := EndpointOf(addrOnly, ""); !errors.Is(err, ErrNoInstance) {
		t.Fatalf("addr-only instance, empty protocol: want ErrNoInstance, got %v", err)
	}
	if _, err := EndpointOf(addrOnly, ProtocolGRPC); !errors.Is(err, ErrNoInstance) {
		t.Fatalf("addr-only instance, grpc: want ErrNoInstance, got %v", err)
	}

	// 有端点但不含目标协议：同样不回退主端点。
	httpOnly := passing("svc", "i2", Endpoint{Protocol: ProtocolHTTP, Addr: "10.0.0.1:8080"})
	httpOnly.Addr = "10.0.0.1:7000"
	if _, err := EndpointOf(httpOnly, ProtocolGRPC); !errors.Is(err, ErrNoInstance) {
		t.Fatalf("http-only instance, grpc: want ErrNoInstance, got %v", err)
	}
}

// TestInstanceValidateRelaxed 锁定 Validate 放宽：Addr 与 Endpoints 至少
// 其一非空；Name/ID 仍必填。
func TestInstanceValidateRelaxed(t *testing.T) {
	cases := []struct {
		name    string
		inst    Instance
		wantErr string
	}{
		{"addr only", Instance{ID: "1", Name: "svc", Addr: "127.0.0.1:80"}, ""},
		{"endpoints only", Instance{ID: "1", Name: "svc",
			Endpoints: []Endpoint{{Protocol: ProtocolGRPC, Addr: "127.0.0.1:9090"}}}, ""},
		{"addr and endpoints", Instance{ID: "1", Name: "svc", Addr: "127.0.0.1:80",
			Endpoints: []Endpoint{{Protocol: ProtocolHTTP, Addr: "127.0.0.1:8080"}}}, ""},
		{"no addr no endpoints", Instance{ID: "1", Name: "svc"},
			"registry: instance addr or endpoints is required"},
		{"missing name", Instance{ID: "1", Addr: "127.0.0.1:80"},
			"registry: instance name is required"},
		{"missing id", Instance{Name: "svc", Addr: "127.0.0.1:80"},
			"registry: instance id is required"},
	}
	for _, c := range cases {
		err := c.inst.Validate()
		if c.wantErr == "" {
			if err != nil {
				t.Fatalf("%s: Validate() = %v, want nil", c.name, err)
			}
			continue
		}
		if err == nil || err.Error() != c.wantErr {
			t.Fatalf("%s: Validate() = %v, want %q", c.name, err, c.wantErr)
		}
	}
}

// TestErrorMessagesKeepSentinels 确保哨兵错误消息稳定（消费方可能在日志
// 断言中匹配）。
func TestErrorMessagesKeepSentinels(t *testing.T) {
	cases := map[error]string{
		ErrClosed:         "registry: watcher closed",
		ErrNoInstance:     "registry: no healthy instance",
		ErrBadName:        "registry: empty or invalid service name",
		ErrNotRegistered:  "registry: instance not registered",
		ErrResolverClosed: "registry: resolver closed",
	}
	for err, want := range cases {
		if err.Error() != want {
			t.Fatalf("%v.Error() = %q, want %q", err, err.Error(), want)
		}
		if !errors.Is(err, err) {
			t.Fatalf("errors.Is(%v, %v) = false", err, err)
		}
	}
}
