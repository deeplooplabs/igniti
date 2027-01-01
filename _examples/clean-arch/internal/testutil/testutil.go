// Package testutil 是示例的测试辅助，只被 _test.go 文件 import：
//
//   - LogRecorder：线程安全地收集日志记录，供断言“某条日志确实记了、带对了字段”；
//   - ComposeStack / Postgres / OpenDatabases / StartKafka：需要真实 PostgreSQL / Kafka 的测试的
//     开关与连接参数，以及只启用一个 starter 的小装配。
//
// 只想静音而不想断言日志时，用 orbittest.Logger(t)：日志接到 t.Log，-v 才可见。
package testutil

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kafkastarter "github.com/deeplooplabs/orbit/contrib/messaging/kafka/starter"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
	"github.com/deeplooplabs/orbit/contrib/start"

	// 维护连接用的 pgx 驱动（驱动名 "pgx"），与 infrastructure/postgres 一致。
	_ "github.com/jackc/pgx/v5/stdlib"
)

// LogRecorder 是收集日志记录的 slog.Handler。被测代码通常在自己的 goroutine 里写日志，
// 所以它并发安全。
type LogRecorder struct {
	sink   *sink       // 同一家族的 handler（With / WithGroup 派生出来的）共享
	prefix []string    // WithGroup 累积的组名
	attrs  []slog.Attr // WithAttrs 累积的属性，键已带上组名
}

type sink struct {
	mu      sync.Mutex
	records []slog.Record
}

// NewLogRecorder 返回一个空记录器。
func NewLogRecorder() *LogRecorder { return &LogRecorder{sink: &sink{}} }

// Logger 返回写到 r 的 logger。
func (r *LogRecorder) Logger() *slog.Logger { return slog.New(r) }

// Enabled 实现 slog.Handler：全部记录。
func (r *LogRecorder) Enabled(context.Context, slog.Level) bool { return true }

// Handle 实现 slog.Handler。
func (r *LogRecorder) Handle(_ context.Context, rec slog.Record) error {
	rec = rec.Clone() // rec 在 Handle 返回后会被复用
	if len(r.attrs) > 0 {
		rec.AddAttrs(r.attrs...)
	}
	r.sink.mu.Lock()
	defer r.sink.mu.Unlock()
	r.sink.records = append(r.sink.records, rec)
	return nil
}

// WithAttrs 实现 slog.Handler：派生出的 handler 给之后每条记录带上 attrs。
func (r *LogRecorder) WithAttrs(attrs []slog.Attr) slog.Handler {
	child := &LogRecorder{sink: r.sink, prefix: r.prefix, attrs: append([]slog.Attr(nil), r.attrs...)}
	for _, a := range attrs {
		child.attrs = append(child.attrs, slog.Attr{Key: r.key(a.Key), Value: a.Value})
	}
	return child
}

// WithGroup 实现 slog.Handler：派生出的 handler 里，之后 WithAttrs 的键都落在 name 组下。
func (r *LogRecorder) WithGroup(name string) slog.Handler {
	return &LogRecorder{sink: r.sink, prefix: append(append([]string(nil), r.prefix...), name), attrs: append([]slog.Attr(nil), r.attrs...)}
}

func (r *LogRecorder) key(key string) string { return strings.Join(append(r.prefix, key), ".") }

// Records 返回迄今收到的记录副本，按记录顺序。
func (r *LogRecorder) Records() []slog.Record {
	r.sink.mu.Lock()
	defer r.sink.mu.Unlock()
	return append([]slog.Record(nil), r.sink.records...)
}

// Find 返回第一条级别为 level、消息为 msg 的记录；没有时返回 false。
func (r *LogRecorder) Find(level slog.Level, msg string) (slog.Record, bool) {
	for _, rec := range r.Records() {
		if rec.Level == level && rec.Message == msg {
			return rec, true
		}
	}
	return slog.Record{}, false
}

// Attr 返回记录里名为 key 的属性值；没有时返回 false。
func Attr(rec slog.Record, key string) (slog.Value, bool) {
	var found slog.Value
	ok := false
	rec.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			found, ok = a.Value, true
			return false
		}
		return true
	})
	return found, ok
}

// WaitFor 轮询直到 cond 为真；超时则让测试失败，并在报错里说明在等什么。
func WaitFor(t testing.TB, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Stack 是本目录 docker-compose.yaml 起的那套 PostgreSQL + Kafka 的连接参数。
// 预建的物理 topic 见 compose 文件里的 init-topics。
type Stack struct {
	// Database 是维护连接的配置：指向共享的 orbit 库，建库、删库用它。
	Database sqlstarter.Database
	// Brokers 是 Kafka 的地址。
	Brokers []string
}

// ComposeStack 在 ORBIT_IT_PRODUCTION=1 时返回 compose 栈的连接参数；未设置时让测试跳过——
// 需要真实 PostgreSQL / Kafka 的测试是选择加入的，默认的 go test ./... 不碰 Docker。
//
//	ORBIT_IT_PRODUCTION=1 go test ./...
func ComposeStack(t testing.TB) Stack {
	t.Helper()
	if os.Getenv("ORBIT_IT_PRODUCTION") != "1" {
		t.Skip("set ORBIT_IT_PRODUCTION=1 to run against the docker compose stack (see README.md)")
	}
	return Stack{
		Database: sqlstarter.Database{
			Driver: "pgx",
			DSN:    "postgres://orbit:orbit@127.0.0.1:15432/orbit?sslmode=disable",
		},
		Brokers: []string{"127.0.0.1:19093"},
	}
}

// databases 给每个测试独占的数据库编号，保证库名在同一个进程里唯一。
var databases atomic.Int64

// Postgres 在 compose 栈里建一个本测试独占的空数据库，返回它的连接配置；测试结束时删掉这个库。
//
// 栈可能同时被别的测试包、甚至一个正在运行的服务实例共用（它们用默认的 orbit 库），
// 独占的库让“outbox 里恰好剩这几行”这类断言不受干扰。
func Postgres(t testing.TB) sqlstarter.Database {
	t.Helper()
	stack := ComposeStack(t)
	admin := stack.Database

	// 库名只含小写字母、数字与下划线，可以直接拼进语句（标识符不能带参数）。
	name := fmt.Sprintf("it_%d_%d", os.Getpid(), databases.Add(1))
	execAsAdmin(t, admin, "CREATE DATABASE "+name)
	t.Cleanup(func() { execAsAdmin(t, admin, "DROP DATABASE "+name+" WITH (FORCE)") })

	cfg := admin
	u, err := url.Parse(cfg.DSN)
	if err != nil {
		t.Fatalf("parse DSN %q: %v", cfg.DSN, err)
	}
	u.Path = "/" + name
	cfg.DSN = u.String()
	return cfg
}

// execAsAdmin 用栈自带的维护连接执行一条语句。
func execAsAdmin(t testing.TB, cfg sqlstarter.Database, statement string) {
	t.Helper()
	db, err := sql.Open(cfg.Driver, cfg.DSN)
	if err != nil {
		t.Errorf("open %q: %v", cfg.DSN, err)
		return
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, statement); err != nil {
		t.Errorf("%s: %v", statement, err)
	}
}

// bootConfig 是只为启用一个 starter 而拼的最小配置：orbit 段里有装配层内嵌的 start.Config
// 与两个 starter 的段。配置由装配层按类型找，所以用不到的段留零值即可。
type bootConfig struct {
	Orbit struct {
		start.Config
		Data      struct{ Database sqlstarter.Config }
		Messaging struct{ Kafka kafkastarter.Config }
	} `yaml:"orbit"`
}

// OpenDatabases 只启用 sql starter，打开 databases 并返回它的产物（业务代码照常按名字取库）。
// 测试结束时 starter 关闭连接池。默认在启动期 Ping，连不上当场失败；不碰数据库的用例传
// sqlstarter.WithoutPing()。
func OpenDatabases(t testing.TB, databases sqlstarter.Config, opts ...sqlstarter.Option) *sqlstarter.Databases {
	t.Helper()
	var cfg bootConfig
	cfg.Orbit.Data.Database = databases
	// opts 是具名的 Option 切片，Starter.With 摊不开它：用 start.WithOptions 转交。
	boot, abort, err := start.New(context.Background(), cfg, start.With(start.WithOptions(sqlstarter.Starter, opts...)))
	if err != nil {
		t.Fatalf("enable the sql starter: %v", err)
	}
	t.Cleanup(abort)
	return sqlstarter.Starter.Get(boot)
}

// StartKafka 只启用 Kafka starter，按 endpoints 连接 compose 栈里的 Kafka（启动期 Ping）。
// ctx 是这次运行的生命周期：取消它，Boot.Run 就按正常关停的顺序停下来。
// 它返回 Bootstrap 与 starter 的产物：消费由 starter 登记的 unit 驱动，测试挂好 handler 之后
// 要自己调 boot.Run；测试结束时 starter 关闭发布器与集群连接。
func StartKafka(t testing.TB, ctx context.Context, endpoints kafkastarter.Config) (*start.Bootstrap, *kafkastarter.Kafka) {
	t.Helper()
	ComposeStack(t) // 未开选择加入时跳过
	var cfg bootConfig
	// 排空预算按 starter 的默认值最多到 40s（inflight 30s + 关 Receiver 10s）：关停预算给足，
	// starter 才不提示预算不足。测试并不真的等它。
	cfg.Orbit.ShutdownTimeout = 45 * time.Second
	cfg.Orbit.Messaging.Kafka = endpoints
	boot, abort, err := start.New(ctx, cfg, start.With(kafkastarter.Starter))
	if err != nil {
		t.Fatalf("enable the kafka starter: %v", err)
	}
	t.Cleanup(abort)
	return boot, kafkastarter.Starter.Get(boot)
}
