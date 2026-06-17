#!/usr/bin/env bash
# EXP-1: reproduce the torn write.
#   1. pause mongo-sink (CDC for events lags)
#   2. drive load for ~20s — PG rows replicate, Mongo events don't
#   3. naive flip env -> target (no orchestrator, no drain)
#   4. resume mongo-sink so the eventual state stabilizes
#   5. assert at least one orders row on target whose order_events doc is MISSING
#
# That missing-events row is the torn cross-store state the lab teaches.
set -euo pipefail
source "$(dirname "$0")/_common.sh"

echo "== EXP-1: torn write via naive flip =="
setup

echo ">> pausing mongo-sink to inject lag skew"
curl -fsS -X PUT "$CONNECT_URL/connectors/mongo-sink/pause" >/dev/null

# Capture the UIDs we create during the lagged window.
created_file=$(mktemp)
trap "rm -f $created_file" EXIT

echo ">> driving load for 20s while mongo-sink is paused"
end=$(( $(date +%s) + 20 ))
while (( $(date +%s) < end )); do
  resp=$(post_order || true)
  if [[ -n "$resp" ]]; then
    echo "$resp" | python3 -c 'import sys,json;print(json.load(sys.stdin)["order_uid"])' >> "$created_file" || true
  fi
  sleep 0.3
done

echo ">> naive flip (no drain): env -> target"
curl -fsS -X POST -H 'content-type: application/json' --data '{"env":"target"}' "$GATEWAY_URL/admin/$TENANT_ID/env" >/dev/null

# Resume so PG side keeps catching up but mongo-sink, once resumed, will still need to drain its lag.
# We assess the torn state BEFORE the mongo sink finishes draining.

echo ">> checking target for torn rows…"
torn=0
while read -r uid; do
  [[ -z "$uid" ]] && continue
  pg_has=$(pgq target-postgres "SELECT count(*) FROM orders WHERE order_uid='${uid}'" 2>/dev/null || echo 0)
  mg_has=$(mgq target-mongo "db.order_events.countDocuments({order_uid:'${uid}'})" 2>/dev/null | tr -d '\r' || echo 0)
  if [[ "$pg_has" == "1" && "${mg_has:-0}" == "0" ]]; then
    torn=$((torn+1))
    if (( torn <= 3 )); then echo "   torn: order_uid=$uid pg=1 mongo_events=0"; fi
  fi
done < "$created_file"

# Now heal so subsequent experiments start clean.
echo ">> resuming mongo-sink"
curl -fsS -X PUT "$CONNECT_URL/connectors/mongo-sink/resume" >/dev/null

if (( torn > 0 )); then
  echo "EXP-1 PASS: observed $torn torn order(s) on target (PG row exists, Mongo events missing)"
  exit 0
fi
echo "EXP-1 FAIL: expected at least one torn order, found 0"
exit 1
