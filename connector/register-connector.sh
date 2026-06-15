#!/usr/bin/env bash
set -e

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
DIR="$(cd "$(dirname "$0")" && pwd)"

echo "Ожидание Kafka Connect..."
until curl -sf "$CONNECT_URL/connectors" > /dev/null; do
  sleep 3
done

echo "Регистрация коннектора..."
curl -X POST "$CONNECT_URL/connectors" \
  -H "Content-Type: application/json" \
  -d @"$DIR/connector-config.json"

echo ""
echo "Статус коннектора:"
sleep 3
curl -sf "$CONNECT_URL/connectors/postgres-connector/status" | python3 -m json.tool
