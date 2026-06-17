#!/usr/bin/env bash
# Full reset between experiments: nuke connectors, consumer groups, CDC topics,
# the PG replication slot, all data on both sides, and the gateway routing
# state. Re-registers connectors at the end so the pipeline is ready for fresh
# load.
set -euo pipefail
source "$(dirname "$0")/_common.sh"

echo ">> full reset"

# 1. Delete connectors. Sink offsets live in a consumer group named connect-<name>;
#    that group lingers after delete and would cause the recreated sink to skip
#    everything already acked. We delete the groups separately below.
for c in pg-source mongo-source pg-sink mongo-sink; do
  curl -s -X DELETE "$CONNECT_URL/connectors/$c" >/dev/null || true
done

# Give the Connect workers a moment to release their consumer-group memberships;
# kafka-consumer-groups --delete refuses while the group is still active.
sleep 6

# 2. Delete sink consumer groups so the recreated sinks re-stream from offset 0.
for g in connect-pg-sink connect-mongo-sink; do
  docker exec kafka kafka-consumer-groups --bootstrap-server kafka:9092 \
    --delete --group "$g" >/dev/null 2>&1 || true
done

# 3. Delete the CDC topics. Without this, old records from previous runs replay
#    into the recreated sink and trip secondary unique constraints (e.g. order_no).
TOPICS=(
  "${TENANT_ID}.pg.public.customers"
  "${TENANT_ID}.pg.public.orders"
  "${TENANT_ID}.pg.public._migration_marker"
  "${TENANT_ID}.pg.public.dbz_signal"
  "${TENANT_ID}.mongo.${MONGO_DB}.order_events"
  "${TENANT_ID}.mongo.${MONGO_DB}._migration_marker"
)
for t in "${TOPICS[@]}"; do
  docker exec kafka kafka-topics --bootstrap-server kafka:9092 \
    --delete --topic "$t" >/dev/null 2>&1 || true
done

# 4. Drop the Debezium PG replication slot. Recreating pg-source will recreate it.
pgq source-postgres \
  "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='dbz_slot';" >/dev/null || true

# 5. Truncate PG on both sides; RESTART IDENTITY also resets the order_no sequence.
for c in source-postgres target-postgres; do
  pgq "$c" "TRUNCATE orders, customers, _migration_marker, dbz_signal RESTART IDENTITY;" >/dev/null
done

# 6. Clean mongo collections on both sides.
for c in source-mongo target-mongo; do
  mgq "$c" \
    "db.order_events.deleteMany({}); db.getCollection('_migration_marker').deleteMany({}); db.dbz_signal.deleteMany({});" >/dev/null
done

# 7. Reset gateway routing.
curl -fsS -X POST -H 'content-type: application/json' --data '{"value":false}'  "$GATEWAY_URL/admin/$TENANT_ID/readonly" >/dev/null
curl -fsS -X POST -H 'content-type: application/json' --data '{"env":"source"}' "$GATEWAY_URL/admin/$TENANT_ID/env"      >/dev/null

# 8. Re-register connectors. Fresh slot, fresh consumer groups, fresh topics.
bash "$(dirname "$0")/../connect/register.sh" >/dev/null

echo ">> reset complete"
