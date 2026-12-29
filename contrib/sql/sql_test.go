package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestConfigValidate(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		want string // 期望的错误子串，空 = 通过
	}{
		{"ok", Config{Driver: "pgx", DSN: "postgres://db"}, ""},
		{"ok with pool", Config{Driver: "pgx", DSN: "d", MaxOpenConns: 10, MaxIdleConns: 5, ConnMaxLifetime: time.Minute, ConnMaxIdleTime: 10 * time.Second}, ""},
		{"pool 零值全部未设置也是合法配置", Config{Driver: "pgx", DSN: "d"}, ""},
		{"driver required", Config{DSN: "d"}, "driver is required"},
		{"dsn required", Config{Driver: "pgx"}, "dsn is required"},
		{"negative max_open_conns", Config{Driver: "p", DSN: "d", MaxOpenConns: -1}, "max_open_conns"},
		{"negative max_idle_conns", Config{Driver: "p", DSN: "d", MaxIdleConns: -1}, "max_idle_conns"},
		{"negative conn_max_lifetime", Config{Driver: "p", DSN: "d", ConnMaxLifetime: -time.Second}, "conn_max_lifetime"},
		{"negative conn_max_idle_time", Config{Driver: "p", DSN: "d", ConnMaxIdleTime: -time.Second}, "conn_max_idle_time"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want containing %q", err, tc.want)
			}
		})
	}
}

func TestOpenValidatesBeforeOpening(t *testing.T) {
	// 非法配置在触碰驱动注册表之前就报错（driver 为空）。
	if _, err := Open(Config{Driver: "", DSN: "x"}); err == nil {
		t.Fatal("Open(empty driver) should fail")
	}
	// 未注册驱动：标准库错误透传（含驱动名）。
	_, err := Open(Config{Driver: "definitely-not-registered", DSN: "x"})
	if err == nil || !strings.Contains(err.Error(), "unknown driver") {
		t.Fatalf("err = %v, want unknown driver", err)
	}
}

func TestOpenBadDSNFailsFast(t *testing.T) {
	// DriverContext 驱动在打开时解析 DSN：构造期就报错（无钩子走 sql.Open，
	// 有钩子走重建连接器），两条路径都拿到同一个解析错误。
	name, _ := registerFake(t, "full")
	_, err := Open(Config{Driver: name, DSN: "bad-dsn"})
	if err == nil || !strings.Contains(err.Error(), "fake: bad dsn") {
		t.Fatalf("no-hook err = %v, want fake: bad dsn", err)
	}
	hook := (&spy{tag: "r"}).hook()
	_, err = Open(Config{Driver: name, DSN: "bad-dsn"}, WithHook(hook))
	if err == nil || !strings.Contains(err.Error(), "fake: bad dsn") {
		t.Fatalf("with-hook err = %v, want fake: bad dsn", err)
	}
}

func TestOpenConnectorErrorWrapped(t *testing.T) {
	// 有钩子时重建连接器（探测后 baseConnector 再调驱动的 OpenConnector）失败，
	// 错误带 "sql: open connector:" 包装。用第一次成功、第二次失败的驱动钉住这条路径。
	drv := &flakyConnectorDriver{}
	name := fmt.Sprintf("fake-flaky-%d", fakeRegCounter.Add(1))
	stdsql.Register(name, drv)
	_, err := Open(Config{Driver: name, DSN: "d"}, WithHook((&spy{tag: "r"}).hook()))
	if err == nil {
		t.Fatal("Open(flaky) should fail on the second connector parse")
	}
	if !strings.Contains(err.Error(), "sql: open connector:") || !strings.Contains(err.Error(), "fake: second parse failed") {
		t.Fatalf("err = %v, want wrapped second-parse failure", err)
	}
}

func TestOpenConnector(t *testing.T) {
	// 手动装配入口：Validate 先行、未知驱动透传、裸 connector 可直接 OpenDB、
	// 带 WithHook 返回包装产物、DSN 二次解析失败带 "sql: open connector:" 包装。
	name, _ := registerFake(t, "full")

	conn, err := OpenConnector(Config{Driver: name, DSN: "dsn"})
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	db := stdsql.OpenDB(conn)
	t.Cleanup(func() { _ = db.Close() })
	rows, err := db.QueryContext(context.Background(), "SELECT oc", int64(1))
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()

	wc, err := OpenConnector(Config{Driver: name, DSN: "dsn"}, WithHook((&spy{tag: "oc"}).hook()))
	if err != nil {
		t.Fatalf("OpenConnector(with hook): %v", err)
	}
	if _, ok := wc.(*hookConnector); !ok {
		t.Fatalf("OpenConnector(with hook) = %T, want *hookConnector", wc)
	}

	// 非法 Config 在触碰驱动注册表之前报错；未知驱动透传。
	_, err = OpenConnector(Config{DSN: "x"})
	if err == nil || !strings.Contains(err.Error(), "driver is required") {
		t.Fatalf("OpenConnector(empty driver) err = %v", err)
	}
	_, err = OpenConnector(Config{Driver: "definitely-not-registered", DSN: "x"})
	if err == nil || !strings.Contains(err.Error(), "unknown driver") {
		t.Fatalf("OpenConnector(unknown driver) err = %v", err)
	}

	// flaky 驱动：探测解析成功、baseConnector 二次解析失败 → "sql: open connector:" 包装。
	drv := &flakyConnectorDriver{}
	fname := fmt.Sprintf("fake-flaky-oc-%d", fakeRegCounter.Add(1))
	stdsql.Register(fname, drv)
	_, err = OpenConnector(Config{Driver: fname, DSN: "d"}, WithHook((&spy{tag: "r"}).hook()))
	if err == nil || !strings.Contains(err.Error(), "sql: open connector:") || !strings.Contains(err.Error(), "fake: second parse failed") {
		t.Fatalf("OpenConnector(flaky) err = %v, want wrapped second-parse failure", err)
	}
}

func TestOpenAppliesPoolSettings(t *testing.T) {
	// 只对显式设置（> 0）的字段调 setter；零值字段保持 sql.DB 默认。
	name, _ := registerFake(t, "full")

	db, err := Open(Config{
		Driver:          name,
		DSN:             "d",
		MaxOpenConns:    5,
		MaxIdleConns:    3,
		ConnMaxLifetime: time.Minute,
		ConnMaxIdleTime: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	st := db.Stats()
	if st.MaxOpenConnections != 5 {
		t.Fatalf("MaxOpenConnections = %d, want 5", st.MaxOpenConnections)
	}

	// 零值 = 未设置：默认不限连接数（MaxIdle / lifetime 无 Stats 字段可读，
	// "0 不设置"由字段的文档语义与 applyPool 只对 > 0 调用保证）。
	db2, err := Open(Config{Driver: name, DSN: "d"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db2.Close()
	st2 := db2.Stats()
	if st2.MaxOpenConnections != 0 {
		t.Fatalf("default MaxOpenConnections = %d, want 0 (unlimited)", st2.MaxOpenConnections)
	}
}

func TestBaseConnector(t *testing.T) {
	// 非 DriverContext 驱动：退回 dsnConnector（Connect 时才真正打开）。
	c, err := baseConnector(plainFakeDriver{}, "dsn")
	if err != nil {
		t.Fatalf("baseConnector: %v", err)
	}
	if _, ok := c.(*dsnConnector); !ok {
		t.Fatalf("baseConnector type = %T, want *dsnConnector", c)
	}
	// DriverContext 驱动：OpenConnector 错误透传。
	_, err = baseConnector(&ctxFakeDriver{err: errors.New("boom")}, "dsn")
	if err == nil || err.Error() != "boom" {
		t.Fatalf("baseConnector err = %v, want boom", err)
	}
	// 成功路径：用驱动给的连接器。
	c, err = baseConnector(&ctxFakeDriver{}, "dsn")
	if err != nil {
		t.Fatalf("baseConnector: %v", err)
	}
	if c == nil {
		t.Fatal("baseConnector returned nil connector")
	}
}

func TestWrapConnector(t *testing.T) {
	base := &fakeConnector{core: &connCore{}}
	// 空钩子列表原样返回 base。
	if got := WrapConnector(base); got != (driver.Connector(base)) {
		t.Fatalf("WrapConnector(no hooks) = %T, want the same base", got)
	}
	// 零值 Hook（没填任何中间件）同样不算包装。
	if got := WrapConnector(base, Hook{}); got != (driver.Connector(base)) {
		t.Fatalf("WrapConnector(zero hook) = %T, want the same base", got)
	}
	// nil base 在装配期 panic。
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("WrapConnector(nil) should panic")
			}
		}()
		_ = WrapConnector(nil)
	}()
}

func TestWrapConnectorPlugsIntoOpenDB(t *testing.T) {
	// WrapConnector 的产物直接交给 sql.OpenDB：数据面被拦截，驱动层收到原样调用。
	core := &connCore{}
	name := fmt.Sprintf("fake-wrap-%d", fakeRegCounter.Add(1))
	stdsql.Register(name, &modernFakeDriver{core: core})

	conn, err := (&modernFakeDriver{core: core}).OpenConnector("dsn")
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	db := stdsql.OpenDB(WrapConnector(conn, (&spy{tag: "w"}).hook()))
	defer db.Close()

	rows, err := db.QueryContext(context.Background(), "SELECT wrapped", int64(1))
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	rows.Close()
	snap := core.snapshot()
	if len(snap.queries) != 1 || snap.queries[0].query != "SELECT wrapped" {
		t.Fatalf("driver saw %+v", snap.queries)
	}
}

// flakyConnectorDriver 第一次 OpenConnector 成功、第二次失败（钉住"有钩子时重建
// 连接器"路径的构造期错误包装：Open 先探测一次、baseConnector 再解析一次）。
type flakyConnectorDriver struct{ calls atomic.Int32 }

func (d *flakyConnectorDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("fake: direct open should not be used")
}

func (d *flakyConnectorDriver) OpenConnector(string) (driver.Connector, error) {
	if d.calls.Add(1) > 1 {
		return nil, errors.New("fake: second parse failed")
	}
	return &flakyConnector{drv: d}, nil
}

// flakyConnector 的 Driver 返回 flaky 驱动本身（这样 baseConnector 才会再次走到
// 它的 OpenConnector，触发第二次解析失败）。
type flakyConnector struct{ drv *flakyConnectorDriver }

func (c *flakyConnector) Connect(context.Context) (driver.Conn, error) {
	return &fullFakeConn{core: &connCore{}}, nil
}

func (c *flakyConnector) Driver() driver.Driver { return c.drv }

// ctxFakeDriver 是 baseConnector 单测用的 DriverContext 假驱动。
type ctxFakeDriver struct{ err error }

func (d *ctxFakeDriver) Open(string) (driver.Conn, error) { return nil, nil }

func (d *ctxFakeDriver) OpenConnector(string) (driver.Connector, error) {
	if d.err != nil {
		return nil, d.err
	}
	return &fakeConnector{core: &connCore{}}, nil
}

// plainFakeDriver 是 baseConnector 单测用的非 DriverContext 假驱动。
type plainFakeDriver struct{}

func (plainFakeDriver) Open(string) (driver.Conn, error) { return nil, nil }
