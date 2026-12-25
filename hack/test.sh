#!/usr/bin/env bash
# 逐个 module 运行测试。
#
# 为什么不能只在根目录 go test ./...：
# Go 的 ./... 不跨 module 边界，contrib/ 下的独立 go.mod 会被静默跳过，造成"全绿"假象。
#
# 本脚本用 bash 内建 glob 自动发现所有 go.mod（无需手维护列表），并检查每个模块目录都在根 go.work 的 use 列表里。
# 另外对不引用本地未发布模块的 module，额外用 GOWORK=off 模拟下游 go get 独立编译。
#
# 默认给每个 module 加 -timeout=120s（防止测试死锁无限挂住 CI）；显式传 -timeout 时以传入值为准。
# 用法：hack/test.sh [额外的 go test 参数，如 -race]
set -euo pipefail
shopt -s globstar nullglob

test_args=("$@")
has_timeout=0
for a in "$@"; do
  case "$a" in
    -timeout* | --timeout*) has_timeout=1 ;;
  esac
done
if [[ "$has_timeout" -eq 0 ]]; then
  test_args+=(-timeout=120s)
fi

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

# 1) 内建 glob 收集所有模块目录（globstar 默认不展开 .git/.idea 等隐藏目录）
declare -A seen=()
dirs=()
for f in **/go.mod; do
  [[ "$f" == */vendor/* ]] && continue
  dir="${f%/*}"
  [[ "$dir" == "$f" ]] && dir="." # 根目录 go.mod（不含 /）
  if [[ -z "${seen[$dir]:-}" ]]; then
    seen[$dir]=1
    dirs+=("$dir")
  fi
done

# 2) 校验 go.work 的 use 覆盖所有模块目录（结果存变量，不建临时文件）
work_json="$(go work edit -json)"
for d in "${dirs[@]}"; do
  dpath="./$d"
  [[ "$d" == "." ]] && dpath="."
  if [[ "$work_json" != *"\"DiskPath\": \"$dpath\""* ]]; then
    echo "错误：模块目录 $d 不在 go.work 的 use 列表中，请补充后重试" >&2
    exit 1
  fi
done

# 3) 逐 module 跑测试（本地联调走 workspace）
for d in "${dirs[@]}"; do
  echo "==> go test ./...  (module: $d)  ${test_args[*]}"
  (cd "$d" && go test "${test_args[@]}" ./...)
done

# 4) 对不依赖本地未发布模块的 module，脱离 workspace 模拟下游 go get 编译
for d in "${dirs[@]}"; do
  if grep -Eq 'github\.com/deeplooplabs/ignite(/[^[:space:]]*)? v[0-9]' "$d/go.mod"; then
    continue # require 本地未打 tag 的模块，需对应模块先打 tag 后才能 GOWORK=off 验证
  fi
  echo "==> GOWORK=off go build ./...  (module: $d)"
  (cd "$d" && GOWORK=off go build ./...)
done
