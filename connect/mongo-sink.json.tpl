{
  "name": "mongo-sink",
  "config": {
    "connector.class": "com.mongodb.kafka.connect.MongoSinkConnector",
    "tasks.max": "1",

    "connection.uri": "mongodb://target-mongo:27017/?replicaSet=rs0",
    "database": "${MONGO_DB}",

    "topics": "${TENANT_ID}.mongo.${MONGO_DB}.order_events,${TENANT_ID}.mongo.${MONGO_DB}._migration_marker",

    "change.data.capture.handler": "com.mongodb.kafka.connect.sink.cdc.debezium.mongodb.MongoDbHandler",

    "topic.override.${TENANT_ID}.mongo.${MONGO_DB}.order_events.collection": "order_events",
    "topic.override.${TENANT_ID}.mongo.${MONGO_DB}._migration_marker.collection": "_migration_marker"
  }
}
