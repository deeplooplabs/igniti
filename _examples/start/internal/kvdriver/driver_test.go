package kvdriver_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/deeplooplabs/orbit/_examples/start/internal/kvdriver"
)

// 驱动虽小，业务代码与测试都靠它的契约：认哪两条语句、键不存在时怎样、DSN 之间是否隔离。
func TestDriver_PutGet(t *testing.T) {
	db := open(t, "driver-putget")
	defer db.Close()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, kvdriver.PutSQL, "a", "1"); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := db.ExecContext(ctx, kvdriver.PutSQL, "a", "2"); err != nil {
		t.Fatalf("put again: %v", err)
	}
	var got string
	if err := db.QueryRowContext(ctx, kvdriver.GetSQL, "a").Scan(&got); err != nil || got != "2" {
		t.Fatalf("get = %q, %v; want the latest value 2", got, err)
	}
	// 键不存在：空结果集，即 sql.ErrNoRows。
	if err := db.QueryRowContext(ctx, kvdriver.GetSQL, "missing").Scan(&got); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("get a missing key = %v, want sql.ErrNoRows", err)
	}
}

// 语句文本的大小写与空白不敏感：调用方不必逐字照抄常量。
func TestDriver_NormalizesQuery(t *testing.T) {
	db := open(t, "driver-normalize")
	defer db.Close()
	ctx := context.Background()

	const lowercase = "select value\nfrom kv\twhere key = ?"
	if _, err := db.ExecContext(ctx, "insert or replace\n  into kv (key, value)\nvalues (?, ?)", "a", "1"); err != nil {
		t.Fatalf("put with reformatted SQL: %v", err)
	}
	var got string
	if err := db.QueryRowContext(ctx, lowercase, "a").Scan(&got); err != nil || got != "1" {
		t.Fatalf("get with reformatted SQL = %q, %v; want 1", got, err)
	}
}

// 一个 DSN 一张表：主库与归档库互不可见。Reset 连表带数据一起清掉。
func TestDriver_DSNsAreIsolated(t *testing.T) {
	main, archive := open(t, "driver-main"), open(t, "driver-archive")
	defer main.Close()
	defer archive.Close()
	ctx := context.Background()

	if _, err := main.ExecContext(ctx, kvdriver.PutSQL, "a", "1"); err != nil {
		t.Fatalf("put: %v", err)
	}
	var got string
	if err := archive.QueryRowContext(ctx, kvdriver.GetSQL, "a").Scan(&got); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the archive DSN sees the main DSN's data: %q, %v", got, err)
	}

	// 同一个 DSN 的新连接看到同一份数据：连接之间共享表，关闭连接不丢数据。
	again := open(t, "driver-main")
	defer again.Close()
	if err := again.QueryRowContext(ctx, kvdriver.GetSQL, "a").Scan(&got); err != nil || got != "1" {
		t.Fatalf("get from another connection = %q, %v; want 1", got, err)
	}

	kvdriver.Reset("driver-main")
	if err := again.QueryRowContext(ctx, kvdriver.GetSQL, "a").Scan(&got); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("get after Reset = %q, %v; want the table to be gone", got, err)
	}
}

// 别的语句一律报错，事务不支持：这是个只会两条语句的玩具，不假装自己是数据库。
func TestDriver_RejectsEverythingElse(t *testing.T) {
	db := open(t, "driver-reject")
	defer db.Close()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "DELETE FROM kv"); err == nil {
		t.Error("DELETE succeeded, want an unsupported-query error")
	}
	if _, err := db.ExecContext(ctx, kvdriver.PutSQL, "only-one-arg"); err == nil {
		t.Error("PUT with one argument succeeded, want an error")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err == nil {
		tx.Rollback()
		t.Error("BeginTx succeeded, want transactions to be unsupported")
	}
}

func open(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	t.Cleanup(func() { kvdriver.Reset(dsn) })
	db, err := sql.Open(kvdriver.Name, dsn)
	if err != nil {
		t.Fatalf("open %s: %v", dsn, err)
	}
	return db
}
