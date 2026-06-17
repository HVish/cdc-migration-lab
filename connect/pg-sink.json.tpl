{
  "name": "pg-sink",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "tasks.max": "1",

    "connection.url": "jdbc:postgresql://target-postgres:5432/${PG_DB}",
    "connection.user": "${PG_USER}",
    "connection.password": "${PG_PASSWORD}",

    "topics": "${TENANT_ID}.pg.public.customers,${TENANT_ID}.pg.public.orders,${TENANT_ID}.pg.public._migration_marker",

    "insert.mode": "upsert",
    "pk.mode": "record_key",
    "pk.fields": "id",
    "delete.enabled": "true",
    "auto.create": "false",
    "auto.evolve": "false",

    "transforms": "route",
    "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.route.regex": "${TENANT_ID}\\.pg\\.public\\.(.*)",
    "transforms.route.replacement": "$1"
  }
}
