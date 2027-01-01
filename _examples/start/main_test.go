package main

import (
	"testing"

	"github.com/deeplooplabs/orbit/_examples/start/internal/exampletest"
)

// 两个装配点跑同一组端到端场景（场景在 exampletest 里）：手工装配的行为就是 Wire 装配的基准。

// 主场景：启用 starter、拼业务组件、Run，走一遍接口，再优雅关停并核对收尾顺序。
func TestRunServesEndToEnd(t *testing.T) { exampletest.ServesEndToEnd(t, run) }

// 业务端口被占：start.New 当场失败，在它之前建好的资源由 New 回滚。
func TestRunFailsFastWhenTheHTTPPortIsTaken(t *testing.T) {
	exampletest.FailsFastWhenTheHTTPPortIsTaken(t, run)
}

// 业务组件取不到配置里的库：装配期报错，此时两个端口都已监听，都要回滚。
func TestRunFailsWhenADatabaseIsNotConfigured(t *testing.T) {
	exampletest.FailsWhenADatabaseIsNotConfigured(t, run)
}
