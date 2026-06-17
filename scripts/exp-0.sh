#!/usr/bin/env bash
# EXP-0: happy-path CDC. Write one order via the gateway; assert it materializes
# in the target PG and target Mongo.
set -euo pipefail
source "$(dirname "$0")/_common.sh"

echo "== EXP-0: happy-path CDC =="
setup

resp=$(post_order)
uid=$(echo "$resp" | python3 -c 'import sys,json;print(json.load(sys.stdin)["order_uid"])')
echo "posted order_uid=$uid"

# Wait up to 30s for CDC to propagate to BOTH target stores.
check_tgt_pg(){ [[ "$(pgq target-postgres "SELECT count(*) FROM orders WHERE order_uid='${uid}'")" == "1" ]]; }
check_tgt_mg(){ [[ "$(mgq target-mongo "db.order_events.countDocuments({order_uid:'${uid}'})" | tr -d '\r')" -ge "1" ]]; }

wait_for 30 check_tgt_pg
wait_for 30 check_tgt_mg

echo "EXP-0 PASS: order $uid replicated to both target stores"
