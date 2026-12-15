#!/usr/bin/env bash
# model-relay 编译脚本：管理台前端 + Go 单二进制
#
# 流程：webui（TypeScript → esbuild → webui/dist，go:embed 进二进制）
#       → go build ./cmd/relay → ./relay
#
# 说明：
# - webui/node_modules 已随仓库附带，无需 npm install，离线可构建。
# - GOCACHE 固定到仓库 .gocache/（已 gitignore），与 chess/server/loc_build.sh 同思路。
# - ./start.sh 会在二进制缺失或源码更新时自动调用本脚本，日常无需手动编译。
#
# 用法：
#   ./build.sh                # 全量编译（前端 + Go）
#   ./build.sh --skip-webui   # 前端无改动，跳过前端构建
set -euo pipefail

cd "$(dirname "$0")"

export GOCACHE="$(env -u GOCACHE go env GOCACHE)"
export GOPROXY="${GOPROXY:-https://goproxy.cn,https://proxy.golang.org,direct}"

if [ "${1:-}" != "--skip-webui" ]; then
  echo "==> build webui (TypeScript → webui/dist)"
  (cd webui && node build.mjs)
else
  echo "==> skip webui"
fi

echo "==> go build relay"
mkdir -p bin
go build -ldflags "-s -w" -o bin/relay ./cmd/relay

echo "==> done: ./bin/relay"
