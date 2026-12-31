// 命令 grpc 演示 *grpc.Server → igniti.Unit（contrib/grpc）：
// 提前 net.Listen、Serve 前完成注册、GracefulStop 优雅关停、预算耗尽强制 Stop 兜底。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"syscall"
	"time"

	"github.com/deeplooplabs/igniti"
	ignitigrpc "github.com/deeplooplabs/igniti/contrib/grpc"
	grpcclient "github.com/deeplooplabs/igniti/contrib/grpc/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Config struct {
	GRPCAddr        string        `yaml:"grpc_addr"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	SelfClient      bool          `yaml:"self_client"` // 是否内置一个周期发 RPC 的演示客户端 Unit
}

type Hooks struct {
	OnReady     func(addr string) // 监听成功后回调实际地址（测试传 ":0" 时用来拿端口）
	SlowEntered chan<- struct{}   // 慢 handler 入口信号（预算耗尽测试用）
}

func defaultConfig() Config {
	return Config{
		GRPCAddr:        "127.0.0.1:19095",
		ShutdownTimeout: 5 * time.Second,
		SelfClient:      true,
	}
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(context.Background(), defaultConfig(), logger, Hooks{}, igniti.WithSignals(os.Interrupt, syscall.SIGTERM)); err != nil {
		logger.Error("exited with error", "err", err)
		os.Exit(1)
	}
	logger.Info("grpc demo exited cleanly")
}

func run(ctx context.Context, cfg Config, logger *slog.Logger, hooks Hooks, extraOpts ...igniti.Option) error {
	// 1) 提前监听：端口冲突同步报错；ln.Addr() 立即可知，demo client 直接拨真实监听地址。
	ln, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc %s: %w", cfg.GRPCAddr, err)
	}
	defer func() { _ = ln.Close() }()

	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 5 * time.Second
	}

	// 2) 必须在 Serve（igniti.Run）之前注册好全部 Service 与拦截器（gRPC 规定 Serve 后禁止再 RegisterService）。
	// ForceServerCodec 让示例不依赖 protoc 生成的 proto 类型；生产 pb 代码去掉它用默认 proto codec 即可。
	srv := grpc.NewServer(
		grpc.ForceServerCodec(jsonCodec{}),
		grpc.UnaryInterceptor(logUnary(logger)),
	)
	srv.RegisterService(&greeterServiceDesc, &greeterImpl{logger: logger, slowEntered: hooks.SlowEntered})

	grpcUnit := igniti.Named("grpc-server", ignitigrpc.New(srv, ln))
	units := []igniti.Unit{grpcUnit}

	// 3) 内置演示客户端也是一个普通 Unit（UnitFunc）：用 Up 内 defer 关闭 ClientConn（收尾只在 Up 内一处）。
	// 韧性（重试/熔断）来自 contrib/grpc/client 的 unary interceptor，全部显式 opt-in：
	// 不配置 policy 就是原生 gRPC 行为；SayHello 是只读幂等调用，才敢显式标记 RetrySafe
	//（写操作必须先有幂等键/去重保障再标记，见 contrib/grpc/client 的 README）。
	if cfg.SelfClient {
		target := ln.Addr().String()
		resilience, err := grpcclient.NewUnaryInterceptor(grpcclient.Config{
			Retry: &grpcclient.RetryPolicy{
				MaxAttempts:    3,
				InitialBackoff: 100 * time.Millisecond,
				MaxBackoff:     time.Second,
			},
			CircuitBreaker: &grpcclient.CircuitBreakerPolicy{
				FailureThreshold: 5,
				OpenDuration:     10 * time.Second,
			},
		})
		if err != nil {
			return err
		}
		units = append(units, igniti.Named("demo-client", igniti.UnitFunc(func(cctx context.Context) error {
			conn, err := grpc.NewClient(target,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(grpc.ForceCodec(jsonCodec{})),
				grpc.WithChainUnaryInterceptor(resilience),
			)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close() }()

			ticker := time.NewTicker(600 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-cctx.Done():
					return nil
				case <-ticker.C:
					// RetrySafe 只标记“这次调用可安全重放”，不提供幂等性本身。
					rctx, cancel := context.WithTimeout(grpcclient.RetrySafe(cctx), 2*time.Second)
					var reply HelloReply
					err := conn.Invoke(rctx, "/demo.Greeter/SayHello", &HelloRequest{Name: "igniti"}, &reply)
					cancel()
					if err != nil {
						logger.Warn("demo rpc failed", "err", err)
						continue
					}
					logger.Info("demo rpc reply", "reply", reply.Message)
				}
			}
		})))
	}

	if hooks.OnReady != nil {
		hooks.OnReady(ln.Addr().String())
	}

	opts := []igniti.Option{
		igniti.WithLogger(logger),
		// Down 内部先调 GracefulStop（停收新请求、等在途 RPC 完成），ctx 预算耗尽则强制 srv.Stop() 并返回 DeadlineExceeded。
		igniti.WithShutdownTimeout(cfg.ShutdownTimeout),
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM),
	}
	opts = append(opts, extraOpts...)
	return igniti.Run(ctx, units, opts...)
}
