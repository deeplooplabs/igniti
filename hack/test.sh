#!/usr/bin/env bash
# 逐个 module 运行测试。
#
# 为什么不能只在根目录 go test ./...：
# Go 的 ./... 不会跨 module 边界，contrib/config、contrib/eventbus 各有独立 go.mod，
# 在根目录跑会被静默跳过，造成"全绿"假象。
#
# 用法：hack/test.sh [额外的 go test 参数，如 -race]
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"

modules=(
  "."
  "contrib"
  "contrib/config"
  "contrib/eventbus"
)

for m in "${modules[@]}"; do
  echo "==> go test ./...  (module: $m)  $*"
  (cd "$root/$m" && go test "$@" ./...)
done

# 对不依赖核心未发布版本的 module，额外验证"脱离 workspace 也能独立编译测试"（模拟下游 go get 场景）。
standalone=("." "contrib/config" "contrib/eventbus")
for m in "${standalone[@]}"; do
  echo "==> GOWORK=off go build ./...  (module: $m)"
  (cd "$root/$m" && GOWORK=off go build ./...)
done
