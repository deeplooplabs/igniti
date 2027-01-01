package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/domain/order"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/postgres"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/internal/testutil"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
)

// 打开与关闭连接池、启动期确认连通都是 sql starter 的事，适配器只取库、迁移。
// 这个用例不需要后端：关掉启动期 Ping 后 starter 不建连接。库名没有配置时错误点名它。
func TestOpenNamesTheDatabaseThatIsNotConfigured(t *testing.T) {
	dbs := testutil.OpenDatabases(t, sqlstarter.Config{
		"other": {Driver: "pgx", DSN: "postgres://orbit:orbit@127.0.0.1:1/other?sslmode=disable"},
	}, sqlstarter.WithoutPing())

	db, err := postgres.Open(context.Background(), dbs)
	if db != nil {
		t.Error("postgres.Open returned a handle although the database is not configured")
	}
	want := `sqlstarter: database "main" is not configured (configured: other)`
	if err == nil || err.Error() != want {
		t.Errorf("Open error = %v, want %s", err, want)
	}
}

// 迁移在启动期执行，连不上就当场失败（不等到第一个请求），错误带上 migrate 的出处。
// 同样不需要后端：starter 不 Ping，由迁移去撞配置里那个没有数据库的端口。
func TestOpenFailsWhenMigrationCannotRun(t *testing.T) {
	dbs := testutil.OpenDatabases(t, sqlstarter.Config{
		postgres.Database: {Driver: "pgx", DSN: "postgres://orbit:orbit@127.0.0.1:1/orbit?sslmode=disable"},
	}, sqlstarter.WithoutPing())

	db, err := postgres.Open(context.Background(), dbs)
	if db != nil {
		t.Error("postgres.Open returned a handle although the migration failed")
	}
	if err == nil || !strings.Contains(err.Error(), "postgres: migrate") {
		t.Errorf("Open error = %v, want the migrate failure of the unreachable database", err)
	}
}

// openStack 在 compose 栈里建一个本测试独占的数据库，经 sql starter 打开它（启动期迁移在这里执行），
// 测试结束时 starter 关闭连接池。
func openStack(t *testing.T) *postgres.DB {
	t.Helper()
	return openDatabase(t, testutil.Postgres(t))
}

func openDatabase(t *testing.T, cfg sqlstarter.Database) *postgres.DB {
	t.Helper()
	db, err := postgres.Open(context.Background(), testutil.OpenDatabases(t, sqlstarter.Config{postgres.Database: cfg}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

// 迁移是幂等的：同一个库被反复打开（对应多个实例首启、或滚动重启）不该报错，
// 第二次打开时表和索引都已经在了。
func TestOpenMigratesIdempotently(t *testing.T) {
	cfg := testutil.Postgres(t)
	for i := range 2 {
		db := openDatabase(t, cfg)
		if err := db.PingContext(context.Background()); err != nil {
			t.Fatalf("ping the database after opening it %d times: %v", i+1, err)
		}
	}
}

func TestOrderRepositoryRoundTrip(t *testing.T) {
	ctx := context.Background()
	db := openStack(t)
	repo := postgres.NewOrderRepository(db)

	o := mustOrder(t, 4200)
	stored, err := repo.Add(ctx, o)
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	if stored.CreatedAt().IsZero() {
		t.Error("Add returned an order without created_at: the database default was not read back")
	}
	if _, err := repo.Add(ctx, o); err == nil {
		t.Error("adding the same order twice succeeded, want a primary key violation")
	}

	found, err := repo.Find(ctx, o.ID())
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if found.Amount() != 4200 || found.Status() != order.StatusCreated || !found.CreatedAt().Equal(stored.CreatedAt()) {
		t.Errorf("Find returned amount=%d status=%q created_at=%s, want the stored order", found.Amount(), found.Status(), found.CreatedAt())
	}
	if _, err := repo.Find(ctx, "no-such-order"); !errors.Is(err, order.ErrNotFound) {
		t.Errorf("Find(missing) error = %v, want it to wrap order.ErrNotFound", err)
	}

	// 订单与它的领域事件落在同一个事务里：各恰好一条。
	assertPending(t, db, o.ID())
	if _, err := repo.Save(ctx, order.Reconstitute("no-such-order", 1, order.StatusConfirmed, stored.CreatedAt())); !errors.Is(err, order.ErrNotFound) {
		t.Errorf("Save(missing) error = %v, want it to wrap order.ErrNotFound", err)
	}

	found.Confirm()
	saved, err := repo.Save(ctx, found)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if saved.Status() != order.StatusConfirmed || saved.Amount() != 4200 {
		t.Errorf("Save returned status=%q amount=%d, want the confirmed order with its amount", saved.Status(), saved.Amount())
	}
	if again, _ := repo.Find(ctx, o.ID()); again.Status() != order.StatusConfirmed {
		t.Errorf("Status() after Save = %q, want confirmed", again.Status())
	}
	// Confirm 没有记录新事件，所以 outbox 里仍然只有下单时的那一条。
	assertPending(t, db, o.ID())
}

func TestOutboxDispatch(t *testing.T) {
	ctx := context.Background()
	db := openStack(t)
	store := postgres.NewOutbox(db)
	repo := postgres.NewOrderRepository(db)

	if _, err := store.Dispatch(ctx, accept(nil), 0); err == nil {
		t.Error("Dispatch with limit 0 succeeded, want error")
	}

	// 按写入顺序（id 升序）分批投递，每批不超过 limit。
	var keys []string
	orders := make([]string, 0, 3)
	for range 3 {
		o := mustOrder(t, 10)
		if _, err := repo.Add(ctx, o); err != nil {
			t.Fatalf("Add: %v", err)
		}
		orders = append(orders, o.ID())
	}
	if n, err := store.Dispatch(ctx, accept(&keys), 2); err != nil || n != 2 {
		t.Fatalf("Dispatch = %d, %v; want 2, nil", n, err)
	}
	if n, err := store.Dispatch(ctx, accept(&keys), 2); err != nil || n != 1 {
		t.Fatalf("Dispatch = %d, %v; want 1, nil", n, err)
	}
	if got := pendingKeys(t, db); len(got) != 0 {
		t.Errorf("after dispatching everything %d events are still pending", len(got))
	}
	if strings.Join(keys, ",") != strings.Join(orders, ",") {
		t.Errorf("events were published for keys %v, want %v in write order", keys, orders)
	}

	// 投递失败：整批回滚，事件留待下个 tick。
	o := mustOrder(t, 20)
	if _, err := repo.Add(ctx, o); err != nil {
		t.Fatalf("Add: %v", err)
	}
	boom := errors.New("broker is down")
	if _, err := store.Dispatch(ctx, func(context.Context, outbox.Event) error { return boom }, 10); !errors.Is(err, boom) {
		t.Fatalf("Dispatch error = %v, want it to wrap the publish error", err)
	}
	if got := pendingKeys(t, db); len(got) != 1 || got[0] != o.ID() {
		t.Errorf("pending events after a failed dispatch = %v, want only %q", got, o.ID())
	}

	// 另一个实例正持有着这行（它的事务还没结束）：SKIP LOCKED 让这一次既不阻塞也不重复投递。
	lock, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	defer func() { _ = lock.Rollback() }()
	if _, err := lock.ExecContext(ctx, `SELECT id FROM outbox WHERE published_at IS NULL FOR UPDATE`); err != nil {
		t.Fatalf("lock pending rows: %v", err)
	}
	if n, err := store.Dispatch(ctx, accept(nil), 10); err != nil || n != 0 {
		t.Errorf("Dispatch while another instance holds the rows = %d, %v; want 0, nil", n, err)
	}
	if err := lock.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	var payload []byte
	if n, err := store.Dispatch(ctx, func(_ context.Context, ev outbox.Event) error {
		payload = ev.Payload
		return nil
	}, 10); err != nil || n != 1 {
		t.Fatalf("Dispatch after the lock was released = %d, %v; want 1, nil", n, err)
	}
	var created order.Created
	if err := json.Unmarshal(payload, &created); err != nil {
		t.Fatalf("payload %s is not an order.Created: %v", payload, err)
	}
	if created.OrderID != o.ID() || created.Amount != 20 {
		t.Errorf("payload decoded to %+v, want the order.created event of %s", created, o.ID())
	}
}

// accept 返回一个全部成功的 publish；events 不为 nil 时按投递顺序记下每个事件的 key。
func accept(keys *[]string) func(context.Context, outbox.Event) error {
	return func(_ context.Context, ev outbox.Event) error {
		if keys != nil {
			*keys = append(*keys, ev.Key)
		}
		return nil
	}
}

// assertPending 断言 outbox 里属于该聚合的待发布事件恰好一条，且就是它的 order.created。
func assertPending(t *testing.T, db *postgres.DB, orderID string) {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT topic, key, payload::text FROM outbox WHERE aggregate_id = $1 AND published_at IS NULL`, orderID)
	if err != nil {
		t.Fatalf("select outbox: %v", err)
	}
	defer rows.Close()
	var events []string
	for rows.Next() {
		var topic, key, payload string
		if err := rows.Scan(&topic, &key, &payload); err != nil {
			t.Fatalf("scan outbox: %v", err)
		}
		var created order.Created
		if err := json.Unmarshal([]byte(payload), &created); err != nil {
			t.Errorf("outbox payload %q is not an order.Created: %v", payload, err)
			continue
		}
		if created.OrderID != orderID {
			t.Errorf("outbox payload = %+v, want the event of order %s", created, orderID)
		}
		events = append(events, fmt.Sprintf("topic=%s key=%s", topic, key))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate outbox: %v", err)
	}
	if want := fmt.Sprintf("topic=%s key=%s", order.CreatedEventName, orderID); len(events) != 1 || events[0] != want {
		t.Errorf("pending events of order %s = %q, want exactly [%s]", orderID, events, want)
	}
}

func pendingKeys(t *testing.T, db *postgres.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT key FROM outbox WHERE published_at IS NULL ORDER BY id`)
	if err != nil {
		t.Fatalf("select outbox: %v", err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatalf("scan outbox: %v", err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate outbox: %v", err)
	}
	return keys
}

func mustOrder(t *testing.T, amount int64) *order.Order {
	t.Helper()
	o, err := order.New(amount)
	if err != nil {
		t.Fatalf("order.New: %v", err)
	}
	return o
}
