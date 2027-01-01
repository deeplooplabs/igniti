package kv_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/deeplooplabs/orbit/_examples/start/internal/exampletest"
	"github.com/deeplooplabs/orbit/_examples/start/internal/kv"
	"github.com/deeplooplabs/orbit/_examples/start/internal/kvdriver"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
	"github.com/deeplooplabs/orbit/contrib/start"
)

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// 构造函数按名字取库：配置里漏了一个库，就在这里报错，错误说明缺的是哪一个。
func TestNew_RequiresBothDatabases(t *testing.T) {
	// 装配层按类型在配置里找 starter 的配置段：测试里用一个只有两段的最小配置。
	cfg := struct {
		start.Config
		Databases sqlstarter.Config
	}{
		Databases: sqlstarter.Config{kv.Main: {Driver: kvdriver.Name, DSN: "kv-missing-archive"}},
	}
	boot, abort, err := start.New(context.Background(), cfg, start.WithWriter(io.Discard), start.With(sqlstarter.Starter))
	if err != nil {
		t.Fatalf("start.New: %v", err)
	}
	defer abort()

	_, _, err = kv.New(sqlstarter.Starter.Get(boot), discard)
	want := `sqlstarter: database "archive" is not configured (configured: main)`
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("New error = %v, want it to contain %q", err, want)
	}
}

// 先查主库，主库没有再查归档库；计数跟着调用走。
func TestStore_GetFallsBackToArchive(t *testing.T) {
	store, dsn, _ := exampletest.NewStore(t)
	ctx := context.Background()

	// 两处都没有：空来源，不算错误。
	if value, source, err := store.Get(ctx, "k"); value != "" || source != "" || err != nil {
		t.Fatalf("get a missing key = %q, %q, %v; want empty source and no error", value, source, err)
	}
	// 只在归档库里有：命中归档库。
	exampletest.Seed(t, dsn.Archive, "k", "old")
	if value, source, err := store.Get(ctx, "k"); value != "old" || source != kv.Archive || err != nil {
		t.Fatalf("get from archive = %q, %q, %v; want old from archive", value, source, err)
	}
	// 主库优先于归档库。
	if err := store.Put(ctx, "k", "new"); err != nil {
		t.Fatalf("put: %v", err)
	}
	if value, source, err := store.Get(ctx, "k"); value != "new" || source != kv.Main || err != nil {
		t.Fatalf("get from main = %q, %q, %v; want new from main", value, source, err)
	}

	if want := (kv.Usage{Gets: 3, Misses: 1, Puts: 1}); store.Usage() != want {
		t.Errorf("usage = %+v, want %+v", store.Usage(), want)
	}
}

// Close 是这个组件的收尾：把使用统计写进主库。它成立的前提是连接池还开着——
// 连接池关了之后再关，写不进去，也只是记一条日志。
func TestStore_CloseWritesUsageWhileThePoolIsOpen(t *testing.T) {
	store, dsn, abort := exampletest.NewStore(t)
	ctx := context.Background()

	_, _, _ = store.Get(ctx, "missing") // 未命中：主库、归档库各查一次
	if err := store.Put(ctx, "k", "v"); err != nil {
		t.Fatalf("put: %v", err)
	}
	store.Close()
	if got, _ := exampletest.Read(t, dsn.Main, kv.StatsKey); got != `{"gets":1,"misses":1,"puts":1}` {
		t.Errorf("stats row = %s, want the usage written by Close", got)
	}

	// 连接池关了之后再收尾：不 panic、不覆盖，统计行保持上一次写入的值。
	abort()
	_, _, _ = store.Get(ctx, "missing")
	store.Close()
	if got, _ := exampletest.Read(t, dsn.Main, kv.StatsKey); got != `{"gets":1,"misses":1,"puts":1}` {
		t.Errorf("stats row after closing twice = %s, want it unchanged", got)
	}
}
