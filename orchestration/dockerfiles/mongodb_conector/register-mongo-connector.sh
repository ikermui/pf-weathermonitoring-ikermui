#!/bin/bash
echo "Registrando MongoDB Source Connector..."
curl -X POST -H "Content-Type: application/json" \
  --data '@/connectors/mongo-source.json' \
  http://connect:8083/connectors
echo "\nMongoDB Source Connector registrado."