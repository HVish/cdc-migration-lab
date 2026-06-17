#!/usr/bin/env bash
# EXP-2: correct cutover via the orchestrator (quiesce -> marker -> drain -> flip).
# Starts from a clean reset (so it's safe to run after exp-1).
set -euo pipefail
source "$(dirname "$0")/_common.sh"

echo "== EXP-2: correct cutover =="
setup

echo ">> driving 15s of normal load (no lag)"
end=$(( $(date +%s) + 15 ))
while (( $(date +%s) < end )); do post_order >/dev/null || true; sleep 0.3; done

echo ">> waiting up to 60s for CDC to catch up..."
deadline=$(( $(date +%s) + 60 ))
while (( $(date +%s) < deadline )); do
  s_pg=$(count_orders source-postgres)
  t_pg=$(count_orders target-postgres)
  s_mg=$(count_events source-mongo)
  t_mg=$(count_events target-mongo)
  echo "   src(pg=$s_pg,mongo=$s_mg)  tgt(pg=$t_pg,mongo=$t_mg)"
  if [[ "$s_pg" == "$t_pg" && "$s_mg" == "$t_mg" && "$s_pg" -gt 0 ]]; then
    echo "   CDC caught up"; break
  fi
  sleep 3
done
[[ "$s_pg" == "$t_pg" && "$s_mg" == "$t_mg" ]] || { echo "EXP-2 FAIL: CDC did not catch up"; exit 1; }

echo ">> running orchestrator cutover"
run_orchestrator cutover --tenant "$TENANT_ID" --to target

echo ">> reconciling"
bash "$(dirname "$0")/reconcile.sh"
echo "EXP-2 PASS"
