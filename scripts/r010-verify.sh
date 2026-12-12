#!/usr/bin/env bash
# r010（run-8c5_b65t）岗位交接核对的一条重跑命令。
# 相同配置 + 相同 26 档历史滚动，复演 待核 / 已办结 / 别人同值生效 三轮，
# 4 路真实读取陪跑并核对全部摘要，产出 evidence/r010-run-8c5_b65t/ 证据包。
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
exec python3 -m examples.handoff_audit all "$@"
