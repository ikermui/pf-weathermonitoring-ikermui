#!/bin/bash
echo "Registrando ClickHouse Sink Connector..."
curl -X POST -H "Content-Type: application/json" \
  --data '@/connectors/tabular-sink.json' \
  http://connect:8083/connectors
echo "\nClickHouse Sink Connector registrado."