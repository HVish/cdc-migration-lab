{
  "name": "pg-source",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",

    "database.hostname": "source-postgres",
    "database.port": "5432",
    "database.user": "${DBZ_USER}",
    "database.password": "${DBZ_PASSWORD}",
    "database.dbname": "${PG_DB}",

    "plugin.name": "pgoutput",
    "slot.name": "dbz_slot",
    "publication.name": "dbz_pub",
    "publication.autocreate.mode": "disabled",

    "topic.prefix": "${TENANT_ID}.pg",
    "table.include.list": "public.customers,public.orders,public._migration_marker",

    "snapshot.mode": "never",

    "signal.data.collection": "public.dbz_signal",
    "heartbeat.interval.ms": "10000",
    "tombstones.on.delete": "true",

    "decimal.handling.mode": "double",
    "time.precision.mode": "connect",

    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "drop"
  }
}
