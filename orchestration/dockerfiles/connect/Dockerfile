FROM confluentinc/cp-kafka-connect:7.5.0

# Instalar los 3 plugins necesarios
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-elasticsearch:latest
RUN confluent-hub install --no-prompt mongodb/kafka-connect-mongodb:latest
RUN confluent-hub install --no-prompt clickhouse/clickhouse-kafka-connect:latest