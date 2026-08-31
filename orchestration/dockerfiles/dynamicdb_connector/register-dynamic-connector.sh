#!/bin/bash
echo "Registrando Elasticsearch Sink Connector..."
curl -X POST -H "Content-Type: application/json" \
  --data '@/connectors/dynamicdb-sink.json' \
  http://connect:8083/connectors
echo "\nElasticsearch Sink Connector registrado."