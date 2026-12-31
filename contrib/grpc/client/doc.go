// Package client provides composable unary gRPC client resilience policies.
//
// It keeps google.golang.org/grpc types at the boundary: pass the interceptor
// returned by NewUnaryInterceptor to grpc.WithChainUnaryInterceptor and create
// the connection with grpc.NewClient. Retries and circuit breaking are disabled
// unless explicitly configured. A retry policy also requires the caller to mark
// each replay-safe RPC context with RetrySafe. Streaming RPCs are not retried.
package client
