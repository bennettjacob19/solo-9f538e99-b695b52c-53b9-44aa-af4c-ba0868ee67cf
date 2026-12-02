#!/usr/bin/env bash
# End-to-end verification of the dynamic whole-core mask fix using REAL
# taskset(1) against a natively started service (the same uvicorn command the
# Docker image runs).  Used in sandboxes without Docker; on a Docker host the
# same driver can target the container's uvicorn host PID (compose sets
# init: true, so do NOT use docker inspect State.Pid which is tini; use):
#   docker compose up -d
#   SRV_PID=$(docker top cpu-core-scheduler -eo pid,args \
#       | awk '/uvicorn app\.main:app/ && !/awk/ {print $1; exit}')
#   .venv/bin/python scripts/verify_dynamic_mask.py \
#       --base-url http://127.0.0.1:8000 --server-pid "$SRV_PID" \
#       --report evidence/mask_redispatch_report.json
# (For the deterministic S1 gate-window race, set JOB_STARTUP_GATE_DELAY_MS=400
#  on the compose service while running this.)
#
# The 400 ms start-gate delay widens the post-bind / pre-GO window so the
# "narrow mask before GO" race is deterministic (same trick as the cancel
# self-test).  It is a test-only knob; docker-compose.yml ships JOB_STARTUP_GATE_DELAY_MS=0.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PORT="${PORT:-8030}"
BASE_URL="${BASE_URL:-http://127.0.0.1:${PORT}}"
PY="${PY:-$ROOT/.venv/bin/python}"
[[ -x "$PY" ]] || PY="$(command -v python3)"

GATE_MS="${JOB_STARTUP_GATE_DELAY_MS:-400}"
SERVER_LOG="$ROOT/evidence/mask_redispatch_server.log"
VERIFY_LOG="$ROOT/evidence/mask_redispatch_verify.log"
REPORT="$ROOT/evidence/mask_redispatch_report.json"
mkdir -p "$ROOT/evidence"

echo "== starting fixed service on ${BASE_URL} (JOB_STARTUP_GATE_DELAY_MS=${GATE_MS}) =="
JOB_STARTUP_GATE_DELAY_MS="${GATE_MS}" \
  "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port "${PORT}" \
  > "$SERVER_LOG" 2>&1 &
SRV_PID=$!
echo "server pid=${SRV_PID} log=${SERVER_LOG}"

cleanup() {
  kill "${SRV_PID}" 2>/dev/null || true
  wait "${SRV_PID}" 2>/dev/null || true
}
trap cleanup EXIT

for i in $(seq 1 60); do
  if "$PY" -c "import urllib.request;urllib.request.urlopen('${BASE_URL}/health',timeout=2)" 2>/dev/null; then
    echo "service healthy after ${i} checks"
    break
  fi
  sleep 0.5
done

echo "== running real-taskset dynamic mask verification =="
set +e
"$PY" scripts/verify_dynamic_mask.py \
  --base-url "${BASE_URL}" --server-pid "${SRV_PID}" \
  --report "${REPORT}" 2>&1 | tee "$VERIFY_LOG"
RC=${PIPESTATUS[0]}
set -e
echo "verify exit code: ${RC}"
exit "${RC}"
