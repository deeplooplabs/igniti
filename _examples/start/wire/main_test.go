package main

import (
	"testing"

	"github.com/deeplooplabs/orbit/_examples/start/internal/exampletest"
)

// 与上级目录的手工装配跑同一组端到端场景：两种装配形态必须行为一致。
// 这里额外盯着的是 Wire 形态特有的两件事——注入器的 cleanup 交给了 Bootstrap（业务组件的收尾先于
// 连接池），以及装配失败时由生成物回滚（含 Bootstrap 里登记的 starter 资源）。

func TestRunServesEndToEnd(t *testing.T) { exampletest.ServesEndToEnd(t, run) }

func TestRunFailsFastWhenTheHTTPPortIsTaken(t *testing.T) {
	exampletest.FailsFastWhenTheHTTPPortIsTaken(t, run)
}

func TestRunFailsWhenADatabaseIsNotConfigured(t *testing.T) {
	exampletest.FailsWhenADatabaseIsNotConfigured(t, run)
}
