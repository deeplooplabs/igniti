// Package kvdriver 是示例专用的 database/sql 驱动：一张进程内的 KV 表。示例因此 clone 下来就能跑，
// 不依赖外部数据库，而业务代码走的是真实的连接池、健康检查与关停流程。
//
// 一个 DSN 对应一张独立的表（主库与归档库是两个 DSN），同一个 DSN 的所有连接共享一张表。
// 它只认两条语句（空白与大小写不敏感），其余一律报错：
//
//	SELECT value FROM kv WHERE key = ?
//	INSERT OR REPLACE INTO kv (key, value) VALUES (?, ?)
//
// 这是演示用的玩具：没有事务、没有类型系统、数据不落盘。
package kvdriver

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
)

// Name 是驱动的注册名，写在配置的 driver 字段里。
const Name = "example-kv"

// 两条受支持的语句。导出它们，让调用方与测试不必手抄 SQL。
const (
	// GetSQL 读一个键；键不存在时返回空结果集。
	GetSQL = "SELECT value FROM kv WHERE key = ?"
	// PutSQL 写一个键，已有则覆盖。
	PutSQL = "INSERT OR REPLACE INTO kv (key, value) VALUES (?, ?)"
)

var (
	getSQL = normalize(GetSQL)
	putSQL = normalize(PutSQL)
)

// 驱动由应用 import 注册：contrib/sql 与它的 starter 都不替你 import 驱动。
func init() {
	sql.Register(Name, kvDriver{})
}

// Reset 清掉一个 DSN 对应的表（连表带数据），测试用它拿到干净的起点。对已经打开的连接同样生效：
// 每条语句执行时才按 DSN 找表，连接自己不缓存表。
func Reset(dsn string) {
	mu.Lock()
	defer mu.Unlock()
	delete(tables, dsn)
}

func normalize(query string) string {
	return strings.ToUpper(strings.Join(strings.Fields(query), " "))
}

type kvDriver struct{}

func (kvDriver) Open(dsn string) (driver.Conn, error) {
	return &conn{dsn: dsn}, nil
}

// 全部表按 DSN 索引。这一把锁只保护查表；表内数据的并发由每张表自己的锁保护。
var (
	mu     sync.Mutex
	tables = map[string]*table{}
)

func tableFor(dsn string) *table {
	mu.Lock()
	defer mu.Unlock()
	t, ok := tables[dsn]
	if !ok {
		t = &table{rows: map[string]string{}}
		tables[dsn] = t
	}
	return t
}

type table struct {
	mu   sync.RWMutex
	rows map[string]string
}

func (t *table) get(key string) (string, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	v, ok := t.rows[key]
	return v, ok
}

func (t *table) put(key, value string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rows[key] = value
}

type conn struct{ dsn string }

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	switch normalize(query) {
	case getSQL:
		return &getStmt{dsn: c.dsn}, nil
	case putSQL:
		return &putStmt{dsn: c.dsn}, nil
	}
	return nil, fmt.Errorf("example-kv: unsupported query %q", query)
}

func (c *conn) Close() error { return nil }

func (c *conn) Begin() (driver.Tx, error) {
	return nil, errors.New("example-kv: transactions are not supported")
}

// getStmt 读一个键：参数 1 个，只能查询。
type getStmt struct{ dsn string }

func (*getStmt) Close() error  { return nil }
func (*getStmt) NumInput() int { return 1 }

func (*getStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errors.New("example-kv: GET is a query, not a statement")
}

func (s *getStmt) Query(args []driver.Value) (driver.Rows, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("example-kv: GET takes exactly 1 argument, got %d", len(args))
	}
	value, ok := tableFor(s.dsn).get(argString(args[0]))
	return &rows{value: value, found: ok}, nil
}

// putStmt 写一个键：参数 2 个，只能执行。
type putStmt struct{ dsn string }

func (*putStmt) Close() error  { return nil }
func (*putStmt) NumInput() int { return 2 }

func (s *putStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errors.New("example-kv: PUT is a statement, not a query")
}

func (s *putStmt) Exec(args []driver.Value) (driver.Result, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("example-kv: PUT takes exactly 2 arguments, got %d", len(args))
	}
	tableFor(s.dsn).put(argString(args[0]), argString(args[1]))
	return driver.RowsAffected(1), nil
}

func argString(v driver.Value) string {
	s, _ := v.(string)
	return s
}

// rows 是至多一行、一列（value）的结果集；键不存在时一行都没有。
type rows struct {
	value string
	found bool
	done  bool
}

func (*rows) Columns() []string { return []string{"value"} }
func (*rows) Close() error      { return nil }

func (r *rows) Next(dest []driver.Value) error {
	if r.done || !r.found {
		return io.EOF
	}
	dest[0] = r.value
	r.done = true
	return nil
}
