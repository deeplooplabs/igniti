package otel

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestServerAndDialOptionsPropagateTraceWithoutRecordingPayload(t *testing.T) {
	ctx := context.Background()
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	meterProvider := sdkmetric.NewMeterProvider()
	t.Cleanup(func() {
		_ = meterProvider.Shutdown(ctx)
		_ = tracerProvider.Shutdown(ctx)
	})
	cfg := Config{
		TracerProvider: tracerProvider,
		MeterProvider:  meterProvider,
		Propagator:     propagation.TraceContext{},
	}
	serverOption, err := NewServerOption(cfg)
	if err != nil {
		t.Fatalf("NewServerOption() error = %v", err)
	}
	dialOption, err := NewDialOption(cfg)
	if err != nil {
		t.Fatalf("NewDialOption() error = %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	server := grpc.NewServer(serverOption, grpc.ForceServerCodec(jsonCodec{}))
	server.RegisterService(&echoServiceDesc, &echoServiceImpl{})
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		select {
		case <-serveDone:
		case <-time.After(time.Second):
			t.Error("gRPC server did not stop")
		}
	})

	conn, err := grpc.NewClient(
		"passthrough:///"+listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(jsonCodec{})),
		dialOption,
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	callerCtx, callerSpan := tracerProvider.Tracer("test-caller").Start(ctx, "caller")
	const payload = "SECRET_RPC_PAYLOAD"
	response := new(echoResponse)
	callCtx, cancel := context.WithTimeout(callerCtx, 3*time.Second)
	err = conn.Invoke(callCtx, "/test.Echo/Say", &echoRequest{Message: payload}, response)
	cancel()
	callerSpan.End()
	if err != nil {
		t.Fatalf("Invoke() error = %v", err)
	}
	if response.Message != "echo:"+payload {
		t.Errorf("response message = %q, want echo response", response.Message)
	}
	if err := tracerProvider.ForceFlush(ctx); err != nil {
		t.Fatalf("TracerProvider.ForceFlush() error = %v", err)
	}

	spans := exporter.GetSpans()
	var caller, client, serverSpan *tracetest.SpanStub
	for i := range spans {
		switch spans[i].SpanKind {
		case trace.SpanKindClient:
			client = &spans[i]
		case trace.SpanKindServer:
			serverSpan = &spans[i]
		default:
			if spans[i].Name == "caller" {
				caller = &spans[i]
			}
		}
	}
	if caller == nil || client == nil || serverSpan == nil {
		t.Fatalf("expected caller/client/server spans, got %+v", spans)
	}
	if client.Parent.SpanID() != caller.SpanContext.SpanID() {
		t.Errorf("client span parent = %v, want caller %v", client.Parent, caller.SpanContext)
	}
	if serverSpan.Parent.SpanID() != client.SpanContext.SpanID() || serverSpan.SpanContext.TraceID() != client.SpanContext.TraceID() {
		t.Errorf("server span parent %v does not continue client span %v", serverSpan.Parent, client.SpanContext)
	}
	if serialized := serializeSpans(spans); strings.Contains(serialized, payload) {
		t.Fatalf("gRPC spans leaked payload: %s", serialized)
	}
}

func TestOptionConstructorsRequireExplicitDependencies(t *testing.T) {
	if _, err := NewServerOption(Config{}); err == nil {
		t.Fatal("NewServerOption(Config{}) error = nil, want non-nil")
	}
	if _, err := NewDialOption(Config{}); err == nil {
		t.Fatal("NewDialOption(Config{}) error = nil, want non-nil")
	}
}

func serializeSpans(spans tracetest.SpanStubs) string {
	var out strings.Builder
	for _, span := range spans {
		fmt.Fprintf(&out, "%s %s", span.Name, span.Status.Description)
		for _, attr := range span.Attributes {
			fmt.Fprintf(&out, " %s=%s", attr.Key, attr.Value.String())
		}
		for _, event := range span.Events {
			fmt.Fprintf(&out, " %s", event.Name)
			for _, attr := range event.Attributes {
				fmt.Fprintf(&out, " %s=%s", attr.Key, attr.Value.String())
			}
		}
	}
	return out.String()
}

type jsonCodec struct{}

func (jsonCodec) Marshal(value any) ([]byte, error)      { return json.Marshal(value) }
func (jsonCodec) Unmarshal(data []byte, value any) error { return json.Unmarshal(data, value) }
func (jsonCodec) Name() string                           { return "json-test" }

type echoRequest struct{ Message string }
type echoResponse struct{ Message string }

type echoService interface {
	Say(context.Context, *echoRequest) (*echoResponse, error)
}

type echoServiceImpl struct{}

func (*echoServiceImpl) Say(_ context.Context, request *echoRequest) (*echoResponse, error) {
	return &echoResponse{Message: "echo:" + request.Message}, nil
}

var echoServiceDesc = grpc.ServiceDesc{
	ServiceName: "test.Echo",
	HandlerType: (*echoService)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Say",
		Handler:    echoSayHandler,
	}},
}

func echoSayHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := new(echoRequest)
	if err := dec(request); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(echoService).Say(ctx, request)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/test.Echo/Say"}
	handler := func(ctx context.Context, request any) (any, error) {
		return srv.(echoService).Say(ctx, request.(*echoRequest))
	}
	return interceptor(ctx, request, info, handler)
}
