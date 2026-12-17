#!/usr/bin/env bash
# gbrain 入口演示。
# 运行：cd omostation-gbrain && bun install && bash examples/gbrain_demo.sh
set -euo pipefail
echo "== 构建 =="
bun run build 2>&1 | tail -3 || true
echo
echo "== CLI =="
command -v gbrain >/dev/null && gbrain --help | head -20 || echo "(未全局安装 gbrain；可用 bun run 调用本地入口)"
