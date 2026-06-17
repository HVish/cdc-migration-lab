{
  "name": "mongo-source",
  "config": {
    "connector.class": "io.debezium.connector.mongodb.MongoDbConnector",
    "tasks.max": "1",

    "mongodb.connection.string": "mongodb://source-mongo:27017/?replicaSet=rs0",
    "topic.prefix": "${TENANT_ID}.mongo",

    "collection.include.list": "${MONGO_DB}.order_events,${MONGO_DB}._migration_marker",

    "capture.mode": "change_streams_update_full",
    "snapshot.mode": "initial",

    "signal.data.collection": "${MONGO_DB}.dbz_signal",
    "tombstones.on.delete": "true"
  }
}
