#!/usr/bin/env bash
# Compare source vs target: row counts + checksums over order_uid.
set -euo pipefail

source "$(dirname "$0")/_common.sh"

pg() { pgq "$@"; }
mg() { mgq "$@"; }

src_orders=$(pg source-postgres "SELECT count(*) FROM orders;")
tgt_orders=$(pg target-postgres "SELECT count(*) FROM orders;")
src_cust=$(pg   source-postgres "SELECT count(*) FROM customers;")
tgt_cust=$(pg   target-postgres "SELECT count(*) FROM customers;")
src_chk=$(pg    source-postgres "SELECT COALESCE(md5(string_agg(order_uid::text, ',' ORDER BY order_uid)),'<empty>') FROM orders;")
tgt_chk=$(pg    target-postgres "SELECT COALESCE(md5(string_agg(order_uid::text, ',' ORDER BY order_uid)),'<empty>') FROM orders;")

src_evt=$(mg source-mongo "db.order_events.countDocuments({})" | tr -d '\r')
tgt_evt=$(mg target-mongo "db.order_events.countDocuments({})" | tr -d '\r')
src_evt_chk=$(mg source-mongo 'const arr=db.order_events.find({},{order_uid:1,_id:0}).sort({order_uid:1}).toArray().map(x=>x.order_uid).join(","); print(arr ? require("crypto").createHash("md5").update(arr).digest("hex") : "<empty>");' | tr -d '\r')
tgt_evt_chk=$(mg target-mongo 'const arr=db.order_events.find({},{order_uid:1,_id:0}).sort({order_uid:1}).toArray().map(x=>x.order_uid).join(","); print(arr ? require("crypto").createHash("md5").update(arr).digest("hex") : "<empty>");' | tr -d '\r')

printf "%-25s %15s %15s %10s\n" "metric" "source" "target" "result"
print_row() { local name=$1 s=$2 t=$3; local r=PASS; [[ "$s" != "$t" ]] && r=FAIL; printf "%-25s %15s %15s %10s\n" "$name" "$s" "$t" "$r"; }

print_row "orders_count"        "$src_orders"  "$tgt_orders"
print_row "customers_count"     "$src_cust"    "$tgt_cust"
print_row "orders_uid_checksum" "$src_chk"     "$tgt_chk"
print_row "order_events_count"  "$src_evt"     "$tgt_evt"
print_row "events_uid_checksum" "$src_evt_chk" "$tgt_evt_chk"

if [[ "$src_orders" == "$tgt_orders" && "$src_cust" == "$tgt_cust" && "$src_chk" == "$tgt_chk" \
   && "$src_evt" == "$tgt_evt" && "$src_evt_chk" == "$tgt_evt_chk" ]]; then
  echo "RECONCILE: PASS"
  exit 0
fi
echo "RECONCILE: FAIL"
exit 1
