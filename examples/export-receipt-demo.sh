#!/usr/bin/env bash
# 导出号 + 回执示例（curl 版）：
#   1) full      带导出号收齐 NDJSON，用回执的 SHA-256 / 记录数核对本地文件
#   2) truncate  下载前 3 行就掐断，轮询回执应得到 incomplete（未完成）
#   3) reuse     同一导出号再提交一次，应得到 409
#
# 用法：
#   ./examples/export-receipt-demo.sh
#   BASE_URL=http://your-host:8000 ./examples/export-receipt-demo.sh
#
# 依赖：bash、curl、python3（仅用于解析回执 JSON）、sha256sum。
set -u

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REQ="${DIR}/requests.csv"
ATT="${DIR}/attempts.csv"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/export-demo.XXXXXX")"
trap 'rm -rf "${WORK}"' EXIT

if command -v sha256sum >/dev/null 2>&1; then
  sha256_of() { sha256sum "$1" | awk '{print $1}'; }
else
  sha256_of() { shasum -a 256 "$1" | awk '{print $1}'; }
fi

# receipt_field <export_id> <json-field>  —— 取回执字段（原样字符串）
receipt_field() {
  curl -sS "${BASE_URL}/exports/$1/receipt" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin).get(sys.argv[1], ""))' "$2"
}

# wait_status <export_id> —— 等到非 in_progress，打印最终 status
wait_status() {
  local st
  for _ in $(seq 1 100); do
    st="$(receipt_field "$1" status 2>/dev/null || true)"
    case "${st}" in
      completed|incomplete) printf '%s' "${st}"; return 0 ;;
    esac
    sleep 0.3
  done
  printf 'timeout:%s' "${st:-unknown}"
}

RAND_TAG="$(date +%s)-$$"

echo "== 目标服务 ${BASE_URL} =="
curl -fsS "${BASE_URL}/healthz" >/dev/null || {
  echo "服务不可达，请先 docker compose up --build 或启动 uvicorn" >&2
  exit 2
}

# ---------------------------------------------------------------------------
# 1) 收齐 + SHA-256 核对
# ---------------------------------------------------------------------------
FULL_ID="demo-full-${RAND_TAG}"
OUT="${DIR}/download-${FULL_ID}.ndjson"
echo
echo "== [full] export_id=${FULL_ID} =="
curl -sS -N \
  -F "requests=@${REQ};type=text/csv" \
  -F "attempts=@${ATT};type=text/csv" \
  -F "export_id=${FULL_ID}" \
  -o "${OUT}" \
  "${BASE_URL}/join"

ST="$(wait_status "${FULL_ID}")"
REMOTE_SHA="$(receipt_field "${FULL_ID}" sha256)"
REMOTE_N="$(receipt_field "${FULL_ID}" record_count)"
LOCAL_SHA="$(sha256_of "${OUT}")"
LOCAL_N="$(wc -l < "${OUT}" | tr -d ' ')"

echo "receipt.status      = ${ST}"
echo "receipt.sha256      = ${REMOTE_SHA}"
echo "local-file.sha256   = ${LOCAL_SHA}"
echo "receipt.record_count= ${REMOTE_N} ; local lines = ${LOCAL_N}"
if [[ "${ST}" == "completed" && "${REMOTE_SHA}" == "${LOCAL_SHA}" \
      && "${REMOTE_N}" == "${LOCAL_N}" ]]; then
  echo "[PASS] 收齐且 SHA-256 / 记录数一致：${OUT}"
  FULL_OK=1
else
  echo "[FAIL] 核对不一致（如下载被截断，哈希会不同）"
  FULL_OK=0
fi

# ---------------------------------------------------------------------------
# 2) 截短：造一个大热文件，只取前 3 行就关闭管道
# ---------------------------------------------------------------------------
TRUNC_ID="demo-trunc-${RAND_TAG}"
BIG_REQ="${WORK}/big-requests.csv"
BIG_ATT="${WORK}/big-attempts.csv"
printf 'request_id,path\nshot,/hot\n' > "${BIG_REQ}"
python3 - "$BIG_ATT" <<'PY'
import sys
n = 120000
with open(sys.argv[1], "w", encoding="utf-8") as f:
    f.write("request_id,n\n")
    for i in range(n):
        f.write(f"shot,{i},pad-{i % 997}\n")
PY

echo
echo "== [truncate] export_id=${TRUNC_ID}（只保留前 3 行后掐断）=="
# head 读满 3 行即退出 -> 管道关闭 -> curl SIGPIPE/写失败 -> 连接断开。
# 预期 curl 非零，用 || true 兜住，不让 set -e / pipefail 中止脚本。
set +e
(
  curl -sS -N \
    -F "requests=@${BIG_REQ};type=text/csv" \
    -F "attempts=@${BIG_ATT};type=text/csv" \
    -F "export_id=${TRUNC_ID}" \
    "${BASE_URL}/join" \
  | head -n 3 > "${WORK}/truncated.ndjson"
) 2>/dev/null
set -e

echo "截短文件行数：$(wc -l < "${WORK}/truncated.ndjson")（每行仍是合法 JSON）"
TST="$(wait_status "${TRUNC_ID}")"
echo "receipt.status = ${TST}"
echo "receipt.error  = $(receipt_field "${TRUNC_ID}" error)"
if [[ "${TST}" == "incomplete" ]]; then
  echo "[PASS] 中途断线，回执正确记为 incomplete（未完成）"
  TRUNC_OK=1
else
  echo "[FAIL] 期望 incomplete，实际 ${TST}"
  TRUNC_OK=0
fi

# ---------------------------------------------------------------------------
# 3) 同号重用 -> 409
# ---------------------------------------------------------------------------
echo
echo "== [reuse] 用同一个 export_id=${FULL_ID} 再提交 =="
CODE="$(curl -sS -o "${WORK}/dup.json" -w '%{http_code}' \
  -F "requests=@${REQ};type=text/csv" \
  -F "attempts=@${ATT};type=text/csv" \
  -F "export_id=${FULL_ID}" \
  "${BASE_URL}/join")"
echo "HTTP ${CODE}: $(cat "${WORK}/dup.json" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d.get("error") or d.get("detail"))' 2>/dev/null || true)"
if [[ "${CODE}" == "409" ]]; then
  echo "[PASS] 已接单的号被拒绝复用"
  REUSE_OK=1
else
  echo "[FAIL] 期望 409，实际 ${CODE}"
  REUSE_OK=0
fi

echo
if (( FULL_OK && TRUNC_OK && REUSE_OK )); then
  echo "全部示例符合预期 ✅"
  exit 0
fi
echo "有示例未通过 ❌"
exit 1
