// Command observability runs an HTTP service instrumented with Igniti and OTel.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"syscall"
	"time"

	"github.com/deeplooplabs/igniti"
	ignitihttp "github.com/deeplooplabs/igniti/contrib/builtin/http"
	"github.com/deeplooplabs/igniti/contrib/telemetry"
	otelslog "github.com/deeplooplabs/igniti/contrib/telemetry/slog"
	"github.com/deeplooplabs/igniti/contrib/web"
	webotel "github.com/deeplooplabs/igniti/contrib/web/otel"
)

func main() {
	endpoint := flag.String("otlp-endpoint", "http://localhost:4318", "OTLP/HTTP base endpoint")
	address := flag.String("http", "127.0.0.1:18080", "HTTP listen address")
	flag.Parse()

	if err := run(context.Background(), *endpoint, *address); err != nil {
		fmt.Fprintln(os.Stderr, "observability example:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, endpoint, address string) (runErr error) {
	providers, err := telemetry.New(ctx, telemetry.Config{
		ServiceName:    "igniti-observability-example",
		ServiceVersion: "0.1.0",
		EndpointURL:    endpoint,
	})
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		runErr = errors.Join(runErr, providers.Close(closeCtx))
	}()

	logHandler, err := otelslog.NewHandler(slog.NewJSONHandler(os.Stderr, nil), providers.LoggerProvider())
	if err != nil {
		return err
	}
	logger := slog.New(logHandler)

	handler, err := newHTTPHandler(logger, webotel.Config{
		TracerProvider: providers.TracerProvider(),
		MeterProvider:  providers.MeterProvider(),
		Propagator:     providers.Propagator(),
	})
	if err != nil {
		return err
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", address, err)
	}
	defer func() { _ = listener.Close() }()

	server, err := web.NewServer(handler, web.WithReadHeaderTimeout(5*time.Second))
	if err != nil {
		return err
	}

	emitter := igniti.NewEmitter()
	if err := providers.ObserveLifecycle(emitter); err != nil {
		return err
	}

	logger.Info("HTTP service ready", "address", listener.Addr().String())
	return igniti.Run(ctx, []igniti.Unit{
		igniti.Named("http", ignitihttp.New(server, listener)),
	},
		igniti.WithLogger(logger),
		igniti.WithEmitter(emitter),
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM),
	)
}

func newHTTPHandler(logger *slog.Logger, cfg webotel.Config) (http.Handler, error) {
	instrumentation, err := webotel.NewServerMiddleware(cfg)
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	mux.Handle("GET /hello", web.Handle(func(w http.ResponseWriter, r *http.Request) error {
		logger.InfoContext(r.Context(), "handled request", "path", r.URL.Path)
		return web.JSON(w, http.StatusOK, map[string]string{"message": "hello from igniti"})
	}))

	// The OTel middleware is outermost so its span context reaches access logs
	// and the application handler.
	return web.Chain(mux, instrumentation, web.AccessLog(logger), web.Recover(logger)), nil
}
