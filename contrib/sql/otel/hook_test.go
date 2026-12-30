package otel

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestNewHookInstrumentsAllOperationsWithoutRecordingSQLData(t *testing.T) {
	ctx := context.Background()
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { _ = provider.Shutdown(ctx) })

	hook, err := NewHook(provider)
	if err != nil {
		t.Fatalf("NewHook() error = %v", err)
	}

	parentCtx, parent := provider.Tracer("test").Start(ctx, "request")
	queryText := "SELECT SECRET_QUERY"
	args := []driver.NamedValue{{Ordinal: 1, Value: "SECRET_ARGUMENT"}}
	rows := &testRows{}
	gotRows, err := hook.Query(func(gotCtx context.Context, gotQuery string, gotArgs []driver.NamedValue) (driver.Rows, error) {
		assertChildContext(t, gotCtx, parent)
		if gotQuery != queryText {
			t.Errorf("query = %q, want unchanged %q", gotQuery, queryText)
		}
		if !reflect.DeepEqual(gotArgs, args) {
			t.Errorf("args = %#v, want unchanged %#v", gotArgs, args)
		}
		return rows, nil
	})(parentCtx, queryText, args)
	if err != nil || gotRows != rows {
		t.Errorf("Query() = (%p, %v), want (%p, nil)", gotRows, err, rows)
	}

	result := &testResult{}
	driverErr := errors.New("SECRET_DRIVER_ERROR")
	gotResult, gotErr := hook.Exec(func(gotCtx context.Context, gotQuery string, gotArgs []driver.NamedValue) (driver.Result, error) {
		assertChildContext(t, gotCtx, parent)
		if gotQuery != queryText || !reflect.DeepEqual(gotArgs, args) {
			t.Errorf("Exec() changed inputs: query=%q args=%#v", gotQuery, gotArgs)
		}
		return result, driverErr
	})(parentCtx, queryText, args)
	if gotResult != result || gotErr != driverErr {
		t.Errorf("Exec() = (%p, %v), want original (%p, %v)", gotResult, gotErr, result, driverErr)
	}

	stmt := &testStmt{}
	prepareQuery := "SELECT SECRET_PREPARE"
	gotStmt, gotErr := hook.Prepare(func(gotCtx context.Context, gotQuery string) (driver.Stmt, error) {
		assertChildContext(t, gotCtx, parent)
		if gotQuery != prepareQuery {
			t.Errorf("Prepare() query = %q, want unchanged %q", gotQuery, prepareQuery)
		}
		return stmt, nil
	})(parentCtx, prepareQuery)
	if gotErr != nil || gotStmt != stmt {
		t.Errorf("Prepare() = (%p, %v), want (%p, nil)", gotStmt, gotErr, stmt)
	}

	txOpts := driver.TxOptions{Isolation: driver.IsolationLevel(2), ReadOnly: true}
	tx := &testTx{}
	gotTx, gotErr := hook.BeginTx(func(gotCtx context.Context, gotOpts driver.TxOptions) (driver.Tx, error) {
		assertChildContext(t, gotCtx, parent)
		if gotOpts != txOpts {
			t.Errorf("BeginTx() opts = %+v, want unchanged %+v", gotOpts, txOpts)
		}
		return tx, nil
	})(parentCtx, txOpts)
	if gotErr != nil || gotTx != tx {
		t.Errorf("BeginTx() = (%p, %v), want (%p, nil)", gotTx, gotErr, tx)
	}

	commitErr := errors.New("SECRET_COMMIT_ERROR")
	if got := hook.Commit(func() error { return commitErr })(); got != commitErr {
		t.Errorf("Commit() error = %v, want original %v", got, commitErr)
	}
	rollbackErr := errors.New("SECRET_ROLLBACK_ERROR")
	if got := hook.Rollback(func() error { return rollbackErr })(); got != rollbackErr {
		t.Errorf("Rollback() error = %v, want original %v", got, rollbackErr)
	}
	parent.End()

	spans := exporter.GetSpans()
	if len(spans) != 7 { // request parent plus the six instrumented operations
		t.Fatalf("exported spans = %d, want 7", len(spans))
	}
	wantNames := map[string]bool{
		"sql.prepare":  false,
		"sql.query":    false,
		"sql.exec":     false,
		"sql.begin_tx": false,
		"sql.commit":   false,
		"sql.rollback": false,
	}
	var serialized strings.Builder
	for _, span := range spans {
		serialized.WriteString(span.Name)
		serialized.WriteString(span.Status.Description)
		if _, ok := wantNames[span.Name]; ok {
			wantNames[span.Name] = true
		}
		for _, attr := range span.Attributes {
			serialized.WriteString(string(attr.Key))
			serialized.WriteString(attr.Value.String())
		}
		for _, event := range span.Events {
			serialized.WriteString(event.Name)
			for _, attr := range event.Attributes {
				serialized.WriteString(string(attr.Key))
				serialized.WriteString(attr.Value.String())
			}
		}
	}
	for name, found := range wantNames {
		if !found {
			t.Errorf("span %q was not exported", name)
		}
	}
	for _, sensitive := range []string{queryText, "SECRET_ARGUMENT", "SECRET_PREPARE", driverErr.Error(), commitErr.Error(), rollbackErr.Error()} {
		if strings.Contains(serialized.String(), sensitive) {
			t.Errorf("span data leaked sensitive value %q: %s", sensitive, serialized.String())
		}
	}
	for _, span := range spans {
		if span.Name == "sql.exec" && span.Status.Code != codes.Error {
			t.Errorf("exec span status = %v, want Error", span.Status.Code)
		}
	}
}

func TestNewHookRejectsNilProvider(t *testing.T) {
	if _, err := NewHook(nil); err == nil {
		t.Fatal("NewHook(nil) error = nil, want non-nil")
	}
}

func assertChildContext(t *testing.T, ctx context.Context, parent trace.Span) {
	t.Helper()
	got := trace.SpanContextFromContext(ctx)
	want := parent.SpanContext()
	if !got.IsValid() || got.TraceID() != want.TraceID() || got.SpanID() == want.SpanID() {
		t.Errorf("next context span = %v, want child of %v", got, want)
	}
}

type testRows struct{}

func (*testRows) Columns() []string         { return nil }
func (*testRows) Close() error              { return nil }
func (*testRows) Next([]driver.Value) error { return io.EOF }

type testResult struct{}

func (*testResult) LastInsertId() (int64, error) { return 1, nil }
func (*testResult) RowsAffected() (int64, error) { return 1, nil }

type testStmt struct{}

func (*testStmt) Close() error  { return nil }
func (*testStmt) NumInput() int { return -1 }
func (*testStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, nil
}
func (*testStmt) Query([]driver.Value) (driver.Rows, error) { return nil, nil }

type testTx struct{}

func (*testTx) Commit() error   { return nil }
func (*testTx) Rollback() error { return nil }
