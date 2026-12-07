#!/usr/bin/env bash
# Worker-crash / cross-process recovery check for the two-worker maintenance page.
#
# Brings the stack up with Docker Compose, runs the HTTP cross-process suite,
# resets to a fresh database, then performs the chaos flow:
#   1. start an external long-read blocker INSIDE the web container tagged
#      application_name=patrol_reader (stands in for a worker-held reader);
#   2. start a CONCURRENTLY detach (waits on the blocker);
#   3. SIGKILL the Gunicorn worker that owns the detach session;
#   4. assert the surviving worker keeps serving and the orphaned detach is
#      still shown as 摘除等待中 from pg_stat_activity;
#   5. disconnect the orphaned session through the page API (any worker);
#   6. assert reconciliation shows 可重试 (stale lease healed to interrupted);
#   7. retry while the reader blocker is alive -> must be refused with the
#      "先结束长读" prompt;
#   8. end the blocker reader through the API, retry FINALIZE -> 已完成.
#
# Usage:  tests/worker_recovery_check.sh [BASE_URL]
# Requires: docker compose v2, curl, python3 (standard library only).
set -euo pipefail

cd "$(dirname "$0")/.."
BASE="${1:-http://127.0.0.1:8000}"
COMPOSE=(docker compose)
PY=python3
FAIL=0

log() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
ok()   { printf '\033[1;32m[PASS]\033[0m %s\n' "$*"; }
bad()  { printf '\033[1;31m[FAIL]\033[0m %s\n' "$*"; FAIL=1; }

# json_get <json> <dotted.key>  (very small stdlib extractor for flat keys)
json_get() {
  "$PY" -c 'import json,sys; d=json.load(sys.stdin); k=sys.argv[1];
for part in k.split("."):
    d=d[int(part)] if isinstance(d,list) else d[part]
print(d)' "$1"
}

wait_http() {
  local path="${1:-/api/status}" tries="${2:-90}"
  for _ in $(seq 1 "$tries"); do
    if curl -sf -m 5 "$BASE$path" >/dev/null 2>&1; then return 0; fi
    sleep 2
  done
  return 1
}

status_json() { curl -s -m 10 "$BASE/api/status"; }

# wait_status <python-predicate-on-status-json> <timeout-seconds>
wait_status() {
  local pred="$1" timeout="${2:-30}" deadline=$((SECONDS+timeout)) s
  while (( SECONDS < deadline )); do
    s="$(status_json)"
    if printf '%s' "$s" | "$PY" -c 'import json,sys; s=json.load(sys.stdin); import os; sys.exit(0 if ('"$pred"') else 1)' 2>/dev/null; then
      printf '%s' "$s"; return 0
    fi
    sleep 0.5
  done
  return 1
}

log "Bring up a fresh Compose stack"
"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
"${COMPOSE[@]}" up --build -d
if ! wait_http /api/status 120; then
  bad "web did not become ready; compose logs:"
  "${COMPOSE[@]}" logs --tail=80 web || true
  exit 1
fi
ok "stack ready at $BASE"

log "Run the cross-process HTTP suite (concurrency + business rules)"
if BASE_URL="$BASE" "$PY" tests/cross_process_scenarios.py; then
  ok "cross_process_scenarios.py passed"
else
  bad "cross_process_scenarios.py failed"
fi

log "Reset to a fresh database for the worker-kill chaos flow"
"${COMPOSE[@]}" down -v >/dev/null 2>&1
"${COMPOSE[@]}" up -d
wait_http /api/status 120
ok "fresh stack ready"

log "Start an external patrol_reader blocker inside the web container"
BLOCKER_CODE='import os,time,psycopg
c=psycopg.connect(os.environ["DATABASE_URL"], autocommit=False, application_name="patrol_reader")
c.execute("SELECT count(*) FROM patrol_log")
time.sleep(7200)'
"${COMPOSE[@]}" exec -d -T web python -c "$BLOCKER_CODE"
sleep 3
wait_status 's["reader"]["active"] and len(s["reader_sessions"])==1' 20 >/dev/null && ok "blocker visible as the unique reader session" || bad "blocker reader not visible"

log "Start a CONCURRENTLY detach (must wait on the blocker)"
DET="$(curl -s -m 15 -X POST "$BASE/api/detach/start")"
echo "$DET"
DWORKER="$(printf '%s' "$DET" | json_get worker_pid)"
DPID="$(printf '%s' "$DET" | json_get pid)"
wait_status 'len(s["detach_sessions"])==1 and s["months"]["old"]["pending_detach"] and s["detach_sessions"][0]["pid"]=='"$DPID" 20 >/dev/null \
  && ok "detach session $DPID waits pending" || bad "detach did not reach waiting state"

log "SIGKILL Gunicorn worker $DWORKER (owner of detach $DPID) inside the container"
"${COMPOSE[@]}" exec -T web python -c "import os,signal; os.kill($DWORKER, signal.SIGKILL)"
sleep 2

S="$(wait_status 's["detach_state"]=="waiting" and any(x["pid"]=='"$DPID"' for x in s["detach_sessions"])' 15 || true)"
SERVE_W="$(printf '%s' "$S" | json_get worker_pid 2>/dev/null || echo ?)"
if [ -n "$S" ] && [ "$SERVE_W" != "$DWORKER" ]; then
  ok "surviving worker $SERVE_W serves; orphan detach $DPID still shown as 摘除等待中"
else
  bad "post-kill waiting state not observed (serve=$SERVE_W)"
fi
curl -sf "$BASE/" | grep -q "摘除等待中" && ok "page renders 摘除等待中 after worker exit" || bad "page missing 摘除等待中"

log "Surviving worker disconnects the orphaned detach session"
DISC="$(curl -s -m 15 -X POST "$BASE/api/detach/disconnect")"
echo "$DISC"
DHANDLER="$(printf '%s' "$DISC" | json_get worker_pid 2>/dev/null || echo ?)"
if printf '%s' "$DISC" | grep -q "\"ok\": true" && [ "$DHANDLER" != "$DWORKER" ]; then
  ok "orphan disconnected by worker $DHANDLER"
else
  bad "disconnect of orphan failed or was handled by killed worker: $DISC"
fi

S="$(wait_status 'not s["detach_sessions"] and s["detach_state"]=="retryable" and s["detach"]["phase"]=="interrupted"' 20 || true)"
[ -n "$S" ] && ok "stale lease reconciled -> 可重试 (phase=interrupted)" || bad "did not reconcile to retryable"
curl -sf "$BASE/" | grep -q "可重试" && ok "page renders 可重试" || bad "page missing 可重试"

log "Survivor registers a current-month log"
INS="$(curl -s -m 15 -X POST "$BASE/api/log/insert" -H 'Content-Type: application/json' \
  -d '{"duty":"混沌恢复班","shift":"早班","note":"worker 退出后存活进程登记"}')"
printf '%s' "$INS" | grep -q '"ok": true' && ok "current-month write accepted" || bad "log insert failed: $INS"

log "Retry while the blocker reader is still alive -> must prompt to end the long read"
REF="$(curl -s -m 15 -X POST "$BASE/api/detach/retry")"
echo "$REF"
if printf '%s' "$REF" | grep -q '"ok": false' && printf '%s' "$REF" | grep -q "先结束长读"; then
  ok "retry refused with the end-long-read prompt"
else
  bad "retry was not refused as required: $REF"
fi

log "End the blocker reader via the API, then retry FINALIZE"
END="$(curl -s -m 15 -X POST "$BASE/api/reader/end")"
echo "$END"
wait_status 'not s["reader"]["active"]' 15 >/dev/null && ok "blocker reader ended" || bad "reader still active"
RET="$(curl -s -m 15 -X POST "$BASE/api/detach/retry")"
echo "$RET"
printf '%s' "$RET" | grep -q '"mode": "finalize"' && ok "retry launched FINALIZE" || bad "FINALIZE not launched: $RET"

DONE="$(wait_status 's["completed"] is True' 25 || true)"
if [ -n "$DONE" ]; then
  ok "database reached 已完成 (pg_inherits detached + 6 rows)"
  curl -sf "$BASE/" | grep -q "已完成" && ok "page renders 已完成" || bad "page missing 已完成"
else
  bad "detach did not complete after recovery"
fi

log "Done. Stack left running at $BASE; tear down with: docker compose down -v"
if [ "$FAIL" -ne 0 ]; then
  echo "worker_recovery_check.sh: FAILURES"
  exit 1
fi
echo "worker_recovery_check.sh: ALL CHECKS PASSED"
