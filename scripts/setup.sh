#!/usr/bin/env bash
# Одноразовая инициализация стенда (запускается сервисом `setup` из docker-compose).
set -euo pipefail
LK=http://lakekeeper:8181
CONNECT=http://connect:8083

echo "[setup] Lakekeeper: bootstrap (повторный вызов вернёт ошибку — это нормально)"
curl -s -X POST "$LK/management/v1/bootstrap" -H 'Content-Type: application/json' \
     -d '{"accept-terms-of-use": true}' || true; echo

echo "[setup] Lakekeeper: warehouse erp_lake → s3://lakehouse/erp (MinIO)"
if curl -sf "$LK/catalog/v1/config?warehouse=erp_lake" >/dev/null; then
  echo "warehouse уже существует"
else
  curl -sf -X POST "$LK/management/v1/warehouse" -H 'Content-Type: application/json' \
       -d @/scripts/warehouse.json; echo
fi

echo "[setup] Debezium: регистрация/обновление коннектора erp-cdc (PUT идемпотентен)"
curl -sf -X PUT "$CONNECT/connectors/erp-cdc/config" -H 'Content-Type: application/json' \
     -d @/scripts/debezium-erp.json; echo
sleep 5
curl -s "$CONNECT/connectors/erp-cdc/status"; echo
echo "[setup] done"
