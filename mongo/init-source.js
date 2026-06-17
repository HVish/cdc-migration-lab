// Mongo source init: change streams require a replica set, so initiate one
// even though it's a single node.

try {
  rs.status();
} catch (err) {
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "source-mongo:27017" }] });
}

// Wait for PRIMARY election (single-node RS still has to elect itself).
for (var i = 0; i < 60; i++) {
  try {
    if (db.hello().isWritablePrimary) { break; }
  } catch (e) { /* not ready yet */ }
  sleep(500);
}

var d = db.getSiblingDB("tenant_db");

if (d.getCollectionNames().indexOf("order_events") < 0) {
  d.createCollection("order_events");
}
d.getCollection("order_events").createIndex({ order_uid: 1 });
d.getCollection("order_events").createIndex({ tenant_id: 1, ts: 1 });

if (d.getCollectionNames().indexOf("_migration_marker") < 0) {
  d.createCollection("_migration_marker");
}
if (d.getCollectionNames().indexOf("dbz_signal") < 0) {
  d.createCollection("dbz_signal");
}

print("source init OK; collections=" + d.getCollectionNames().join(","));
