#!/usr/bin/env bash
# EXP-3: env-scoped sequence collision.
# Without advanceSequences, after cutover the target's orders.order_no sequence
# restarts near 1 and collides with order_no values copied over from source.
# Starts from a clean reset.
set -euo pipefail
source "$(dirname "$0")/_common.sh"

echo "== EXP-3: env-scoped sequence bug =="
setup

echo ">> driving 10s of load to seed source with order_no > 1"
end=$(( $(date +%s) + 10 ))
while (( $(date +%s) < end )); do post_order >/dev/null || true; sleep 0.3; done

echo ">> waiting up to 60s for CDC to catch up..."
deadline=$(( $(date +%s) + 60 ))
while (( $(date +%s) < deadline )); do
  s_pg=$(count_orders source-postgres)
  t_pg=$(count_orders target-postgres)
  if [[ "$s_pg" == "$t_pg" && "$s_pg" -gt 0 ]]; then break; fi
  sleep 3
done
[[ "$s_pg" == "$t_pg" ]] || { echo "EXP-3 FAIL: CDC didn't catch up (src=$s_pg tgt=$t_pg)"; exit 1; }

echo ">> running cutover WITH --skip-advance (the buggy version)"
run_orchestrator cutover --tenant "$TENANT_ID" --to target --skip-advance

echo ">> POST /orders to target — expect a duplicate order_no collision"
http_code=$(curl -s -o /tmp/exp3-resp -w '%{http_code}' -X POST \
  -H 'content-type: application/json' --data '{"total_cents":4242}' "$GATEWAY_URL/orders")
body=$(cat /tmp/exp3-resp)
echo "   status=$http_code body=$body"
if [[ "$http_code" -ge 500 ]] && [[ "$body" == *duplicate* || "$body" == *unique* || "$body" == *order_no* ]]; then
  echo "   collision observed (this IS the bug)"
else
  echo "EXP-3 FAIL: expected duplicate/unique-key collision, got status=$http_code body=$body"
  exit 1
fi

echo ">> advancing target sequence manually, retrying"
pgq target-postgres "SELECT setval(pg_get_serial_sequence('orders','order_no'), (SELECT COALESCE(MAX(order_no),0)+1000 FROM orders), true);" >/dev/null

http_code=$(curl -s -o /tmp/exp3-resp -w '%{http_code}' -X POST \
  -H 'content-type: application/json' --data '{"total_cents":4242}' "$GATEWAY_URL/orders")
body=$(cat /tmp/exp3-resp)
echo "   status=$http_code body=$body"
[[ "$http_code" -lt 300 ]] || { echo "EXP-3 FAIL: post-advance write still failed"; exit 1; }

echo "EXP-3 PASS: reproduced collision, then fixed via setval(...) on order_no"
