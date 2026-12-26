// 命令 grpc 演示 *grpc.Server → ignite.Unit（contrib/grpc）：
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

	"github.com/deeplooplabs/ignite"
	ignitegrpc "github.com/deeplooplabs/ignite/contrib/grpc"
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
	if err := run(context.Background(), defaultConfig(), logger, Hooks{}, ignite.WithSignals(os.Interrupt, syscall.SIGTERM)); err != nil {
		logger.Error("exited with error", "err", err)
		os.Exit(1)
	}
	logger.Info("grpc demo exited cleanly")
}

func run(ctx context.Context, cfg Config, logger *slog.Logger, hooks Hooks, extraOpts ...ignite.Option) error {
	// 1) 提前监听：端口冲突同步报错；ln.Addr() 立即可知，demo client 直接拨真实监听地址。
	ln, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc %s: %w", cfg.GRPCAddr, err)
	}
	defer func() { _ = ln.Close() }()

	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 5 * time.Second
	}

	// 2) 必须在 Serve（ignite.Run）之前注册好全部 Service 与拦截器（gRPC 规定 Serve 后禁止再 RegisterService）。
	// ForceServerCodec 让示例不依赖 protoc 生成的 proto 类型；生产 pb 代码去掉它用默认 proto codec 即可。
	srv := grpc.NewServer(
		grpc.ForceServerCodec(jsonCodec{}),
		grpc.UnaryInterceptor(logUnary(logger)),
	)
	srv.RegisterService(&greeterServiceDesc, &greeterImpl{logger: logger, slowEntered: hooks.SlowEntered})

	grpcUnit := ignite.Named("grpc-server", ignitegrpc.New(srv, ln))
	units := []ignite.Unit{grpcUnit}

	// 3) 内置演示客户端也是一个普通 Unit（UnitFunc）：用 Run 内 defer 关闭 ClientConn（收尾只在 Run 内一处）。
	if cfg.SelfClient {
		target := ln.Addr().String()
		units = append(units, ignite.Named("demo-client", ignite.UnitFunc(func(cctx context.Context) error {
			conn, err := grpc.NewClient(target,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(grpc.ForceCodec(jsonCodec{})),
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
					rctx, cancel := context.WithTimeout(cctx, 2*time.Second)
					var reply HelloReply
					err := conn.Invoke(rctx, "/demo.Greeter/SayHello", &HelloRequest{Name: "ignite"}, &reply)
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

	opts := []ignite.Option{
		ignite.WithLogger(logger),
		// Shutdown 内部先调 GracefulStop（停收新请求、等在途 RPC 完成），ctx 预算耗尽则强制 srv.Stop() 并返回 DeadlineExceeded。
		ignite.WithShutdownTimeout(cfg.ShutdownTimeout),
		ignite.WithSignals(os.Interrupt, syscall.SIGTERM),
	}
	opts = append(opts, extraOpts...)
	return ignite.Run(ctx, units, opts...)
}
