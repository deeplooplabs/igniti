// Package kv 是示例的业务组件：一个极简的 KV 存储，背后是 orbit.data.databases 里配置的两个连接池。
//
// 它演示业务组件怎么接进装配层：构造函数拿 starter 的产物（*sqlstarter.Databases）与装配层的日志器，
// 返回值是 Wire provider 的形状 (T, func(), error)；收尾要回到 Bootstrap 的收尾表里，而不是自己 defer。
package kv

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/deeplooplabs/orbit/_examples/start/internal/kvdriver"
	sqlstarter "github.com/deeplooplabs/orbit/contrib/sql/starter"
)

// 两个库在 orbit.data.databases 里的键，与配置文件逐字对应。
const (
	// Main 是主库：读写都走它。
	Main = "main"
	// Archive 是归档库：主库没有的键再到这里找一遍。
	Archive = "archive"
	// StatsKey 是关停时写进主库的使用统计的键。
	StatsKey = "_stats"
)

// Usage 是一次运行期间的调用计数。
type Usage struct {
	Gets   int64 `json:"gets"`
	Misses int64 `json:"misses"`
	Puts   int64 `json:"puts"`
}

// Store 是 KV 存储。零值不可用，用 New 构造。
type Store struct {
	main    *sql.DB
	archive *sql.DB
	logger  *slog.Logger

	gets   atomic.Int64
	misses atomic.Int64
	puts   atomic.Int64
}

// New 按名字从 starter 的产物里取两个库，取不到就报错：配置里漏了一个库，在装配期就暴露，
// 不会拖到第一次请求才失败。
//
// 返回值是 Wire provider 的形状 (T, func(), error)：第二个值是它的收尾，Wire 把它并进注入器的
// cleanup 链；手工装配时用 Bootstrap.Cleanup 登记。
func New(dbs *sqlstarter.Databases, logger *slog.Logger) (*Store, func(), error) {
	main, err := dbs.Get(Main)
	if err != nil {
		return nil, nil, err
	}
	archive, err := dbs.Get(Archive)
	if err != nil {
		return nil, nil, err
	}
	s := &Store{main: main, archive: archive, logger: logger}
	return s, s.Close, nil
}

// Get 先查主库，主库没有再查归档库。source 是命中的库名（Main 或 Archive），两处都没有时为空。
func (s *Store) Get(ctx context.Context, key string) (value, source string, err error) {
	s.gets.Add(1)
	for _, pool := range []struct {
		name string
		db   *sql.DB
	}{{Main, s.main}, {Archive, s.archive}} {
		var v string
		err := pool.db.QueryRowContext(ctx, kvdriver.GetSQL, key).Scan(&v)
		switch {
		case err == nil:
			return v, pool.name, nil
		case errors.Is(err, sql.ErrNoRows):
			// 这一个库里没有，接着看下一个。
		default:
			return "", "", fmt.Errorf("kv: get %q from %s: %w", key, pool.name, err)
		}
	}
	s.misses.Add(1)
	return "", "", nil
}

// Put 把一个键写进主库。
func (s *Store) Put(ctx context.Context, key, value string) error {
	if _, err := s.main.ExecContext(ctx, kvdriver.PutSQL, key, value); err != nil {
		return fmt.Errorf("kv: put %q: %w", key, err)
	}
	s.puts.Add(1)
	return nil
}

// Usage 返回迄今的调用计数。
func (s *Store) Usage() Usage {
	return Usage{Gets: s.gets.Load(), Misses: s.misses.Load(), Puts: s.puts.Load()}
}

// Close 是业务组件的收尾：把使用统计落进主库。它不带参数、不返回 error——Wire 的 cleanup 就是这个
// 形状；需要报错时改登记 orbit.Closer（orbit.CloseFunc）。
//
// 这一步要用主库的连接池，所以必须跑在连接池关闭之前。收尾按登记的逆序执行，把它登记在 starter
// 启用之后（Bootstrap.Cleanup）就够了：先关业务组件，再关它们用到的连接池与监听。
// 写失败只记日志——收尾链上的其他资源照样要关。
func (s *Store) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw, err := json.Marshal(s.Usage())
	if err == nil {
		_, err = s.main.ExecContext(ctx, kvdriver.PutSQL, StatsKey, string(raw))
	}
	if err != nil {
		s.logger.Warn("kv: flush usage stats", "err", err)
	}
}
