package ignite_test

import (
	"io"
	"log/slog"
	"os"
	"testing"
)

// TestMain 把默认 logger 换成丢弃 handler，避免生命周期日志淹没测试输出。
// 框架自身从不调用 slog.SetDefault；这是测试自己的显式选择。
func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	os.Exit(m.Run())
}
