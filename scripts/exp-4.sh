#!/usr/bin/env bash
# EXP-4: abort path / budget. Keep mongo-sink paused so the marker never reaches
# target Mongo. Orchestrator's 60s context deadline fires; it aborts, lifts
# readonly, leaves env=source. No data loss.
set -euo pipefail
source "$(dirname "$0")/_common.sh"

echo "== EXP-4: budget-driven abort =="
setup

echo ">> driving 10s of load so 'no data loss' actually means something"
end=$(( $(date +%s) + 10 ))
while (( $(date +%s) < end )); do post_order >/dev/null || true; sleep 0.3; done

src_before=$(count_orders source-postgres)
echo ">> source has $src_before orders before the (doomed) cutover attempt"

echo ">> pausing mongo-sink (so target Mongo can never see the marker)"
curl -fsS -X PUT "$CONNECT_URL/connectors/mongo-sink/pause" >/dev/null

t0=$(date +%s)
# Use a short budget so the test is fast — same fail-closed code path as 60s.
set +e
run_orchestrator cutover --tenant "$TENANT_ID" --to target --budget 20s
rc=$?
set -e
elapsed=$(( $(date +%s) - t0 ))
echo ">> orchestrator exited rc=$rc after ${elapsed}s"

# Resume so the rest of the lab stays usable.
curl -fsS -X PUT "$CONNECT_URL/connectors/mongo-sink/resume" >/dev/null

state=$(curl -fsS "$GATEWAY_URL/admin/$TENANT_ID" | python3 -c 'import sys,json;d=json.load(sys.stdin);print(d["state"]["env"], d["state"]["readonly"])')
echo ">> gateway state: $state"
env_now=$(echo "$state" | awk '{print $1}')
ro_now=$(echo "$state" | awk '{print $2}')

src_after=$(count_orders source-postgres)

if [[ "$rc" -ne 0 && "$env_now" == "source" && "$ro_now" == "False" && "$src_before" == "$src_after" ]]; then
  echo "EXP-4 PASS: aborted (rc=$rc), env stayed source, readonly lifted, source unchanged (orders=$src_after)"
  exit 0
fi
echo "EXP-4 FAIL: rc=$rc env=$env_now ro=$ro_now src_before=$src_before src_after=$src_after"
exit 1
