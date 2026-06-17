FROM confluentinc/cp-kafka-connect:7.6.0

USER root

# Install the four plugins we need:
#   - Debezium Postgres source
#   - Debezium Mongo source
#   - Confluent JDBC sink  (used as Postgres sink)
#   - MongoDB sink
RUN confluent-hub install --no-prompt debezium/debezium-connector-postgresql:2.5.4 \
 && confluent-hub install --no-prompt debezium/debezium-connector-mongodb:2.5.4 \
 && confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.6 \
 && confluent-hub install --no-prompt mongodb/kafka-connect-mongodb:1.13.0

# Postgres JDBC driver (the Confluent JDBC plugin ships without it).
RUN curl -fsSL -o /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc/lib/postgresql-42.7.3.jar \
    https://jdbc.postgresql.org/download/postgresql-42.7.3.jar

USER appuser
