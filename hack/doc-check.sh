#!/usr/bin/env bash
# 核对文档里引用的 ignite 自有标识符在代码中确实存在（实现与范围见 hack/doccheck/main.go）。
# 用法：hack/doc-check.sh [额外的 markdown 文件...]
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

exec go run hack/doccheck/main.go "$@"
