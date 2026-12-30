// Package otel provides OpenTelemetry instrumentation for Igniti's SQL hooks.
package otel

import (
	"context"
	"database/sql/driver"
	"errors"

	ignitisql "github.com/deeplooplabs/igniti/contrib/sql"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "github.com/deeplooplabs/igniti/contrib/sql/otel"

// NewHook returns a driver-level SQL Hook that creates one client span for
// each prepare, query, exec, begin, commit, and rollback call. The original
// query, arguments, transaction options, results, and errors pass through
// unchanged. Query text, arguments, and raw error messages are never recorded.
//
// Query spans cover the driver call through its return; they do not extend
// through row iteration or Rows.Close. Commit and rollback hooks have no
// context in database/sql's driver API, so those spans are roots rather than
// children of the transaction's request span.
func NewHook(provider trace.TracerProvider) (ignitisql.Hook, error) {
	if provider == nil {
		return ignitisql.Hook{}, errors.New("sql/otel: nil tracer provider")
	}

	tracer := provider.Tracer(instrumentationName)
	return ignitisql.Hook{
		Prepare: func(next ignitisql.PrepareFunc) ignitisql.PrepareFunc {
			return func(ctx context.Context, query string) (driver.Stmt, error) {
				ctx, span := tracer.Start(ctx, "sql.prepare", trace.WithSpanKind(trace.SpanKindClient))
				stmt, err := next(ctx, query)
				endSpan(span, err, "prepare")
				return stmt, err
			}
		},
		Query: func(next ignitisql.QueryFunc) ignitisql.QueryFunc {
			return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
				ctx, span := tracer.Start(ctx, "sql.query", trace.WithSpanKind(trace.SpanKindClient))
				rows, err := next(ctx, query, args)
				endSpan(span, err, "query")
				return rows, err
			}
		},
		Exec: func(next ignitisql.ExecFunc) ignitisql.ExecFunc {
			return func(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
				ctx, span := tracer.Start(ctx, "sql.exec", trace.WithSpanKind(trace.SpanKindClient))
				result, err := next(ctx, query, args)
				endSpan(span, err, "exec")
				return result, err
			}
		},
		BeginTx: func(next ignitisql.BeginTxFunc) ignitisql.BeginTxFunc {
			return func(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
				ctx, span := tracer.Start(ctx, "sql.begin_tx", trace.WithSpanKind(trace.SpanKindClient))
				tx, err := next(ctx, opts)
				endSpan(span, err, "begin transaction")
				return tx, err
			}
		},
		Commit: func(next ignitisql.CommitFunc) ignitisql.CommitFunc {
			return func() error {
				_, span := tracer.Start(context.Background(), "sql.commit", trace.WithSpanKind(trace.SpanKindClient))
				err := next()
				endSpan(span, err, "commit")
				return err
			}
		},
		Rollback: func(next ignitisql.RollbackFunc) ignitisql.RollbackFunc {
			return func() error {
				_, span := tracer.Start(context.Background(), "sql.rollback", trace.WithSpanKind(trace.SpanKindClient))
				err := next()
				endSpan(span, err, "rollback")
				return err
			}
		},
	}, nil
}

func endSpan(span trace.Span, err error, operation string) {
	if err != nil {
		span.SetStatus(codes.Error, operation+" failed")
	}
	span.End()
}
