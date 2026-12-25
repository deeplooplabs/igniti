package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/grpc"
)

// 本文件手写最小 gRPC 服务定义（ServiceDesc）+ JSON 编解码器，因此不需要安装 protoc / protoc-gen-go。
// 真实业务项目推荐正常编写 .proto 用 protoc 生成 pb 代码；这里的手写 ServiceDesc 结构与生成的代码完全同构：
// 把 jsonCodec 换成默认 proto codec（grpc 默认即是 proto，不传 ForceCodec/ForceServerCodec 即可），
// 把 Handler 换成 pb 生成的 SayHello handler 就是标准形态。

// jsonCodec 实现 google.golang.org/grpc/encoding.Codec。
type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (jsonCodec) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
func (jsonCodec) Name() string                       { return "json" }

type HelloRequest struct {
	Name string `json:"name"`
}

type HelloReply struct {
	Message string `json:"message"`
}

// greeterServer 是服务实现接口（HandlerType 必须传它的指针）。
type greeterServer interface {
	SayHello(ctx context.Context, req *HelloRequest) (*HelloReply, error)
}

var greeterServiceDesc = grpc.ServiceDesc{
	ServiceName: "demo.Greeter",
	HandlerType: (*greeterServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "SayHello",
			Handler:    sayHelloHandler,
		},
	},
	Streams: []grpc.StreamDesc{},
}

func sayHelloHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(HelloRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(greeterServer).SayHello(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/demo.Greeter/SayHello"}
	handler := func(ctx context.Context, req any) (any, error) {
		return srv.(greeterServer).SayHello(ctx, req.(*HelloRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// greeterImpl 是业务实现。
type greeterImpl struct {
	logger      *slog.Logger
	slowEntered chan<- struct{} // 测试同步点：收到 Name=="slow" 请求进入慢处理前通知测试线程
}

func (s *greeterImpl) SayHello(ctx context.Context, req *HelloRequest) (*HelloReply, error) {
	s.logger.InfoContext(ctx, "SayHello called", "name", req.Name)
	if req.Name == "slow" {
		// 故意模拟"不响应 ctx 取消的慢 handler"：用来演示 Shutdown 预算耗尽后 srv.Stop() 强制断开兜底。
		if s.slowEntered != nil {
			select {
			case s.slowEntered <- struct{}{}:
			default:
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return &HelloReply{Message: fmt.Sprintf("hello, %s", req.Name)}, nil
}

// logUnary 演示普通 gRPC 拦截器：contrib/grpc 只接管 Serve/Shutdown 生命周期，原生 ServerOption 完全不受影响。
func logUnary(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		logger.DebugContext(ctx, "rpc done", "method", info.FullMethod, "elapsed", time.Since(start).String(), "err", err)
		return resp, err
	}
}
