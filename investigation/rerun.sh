#!/usr/bin/env bash
# 接班人一键重跑：生成独立样本 -> 起服务 -> 三类探针 -> 收尾
# 用法: bash investigation/rerun.sh [端口]
set -euo pipefail

PORT="${1:-8071}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/marlwindow-rerun.XXXXXX")"
ARCHIVE="$WORK/archive"
OUT="$ROOT/investigation/runs/rerun-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUT"

echo "[1/5] 生成确定性样本: $ARCHIVE"
python3 -m marlwindow.demo --out "$ARCHIVE"

echo "[2/5] 启动服务 127.0.0.1:$PORT (日志 $WORK/server.log)"
python3 -m marlwindow --archive "$ARCHIVE" --port "$PORT" >"$WORK/server.log" 2>&1 &
PID=$!
cleanup() {
  kill "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT
for _ in $(seq 1 50); do
  curl -sf "http://127.0.0.1:$PORT/api/state" >/dev/null && break
  sleep 0.1
done

URL="http://127.0.0.1:$PORT"
echo "[3/5] 冷读间隔对照 (gap 42ms vs 0ms，驻留=0)"
python3 -m investigation.gapcheck --url "$URL" --out "$OUT"

echo "[4/5] 两种慢现场 + 在线调档(workers 2->6) + 复原，3 波"
python3 -m investigation.probe all --url "$URL" --out "$OUT" --waves 3

echo "[5/5] 慢读暂停期间的线程/TCP 状态采样"
python3 -m investigation.threads --url "$URL" --out "$OUT"

cp "$WORK/server.log" "$OUT/server.log"
echo "完成，原始观测目录: $OUT"
ls -1 "$OUT"
