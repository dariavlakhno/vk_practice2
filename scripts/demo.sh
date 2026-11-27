#!/usr/bin/env bash
# Полный прогон варианта 1. Запуск из папки pr2_var1:  bash scripts/demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."
TRINO="docker compose exec -T trino trino --output-format ALIGNED"
PSQL="docker compose exec -T pg-erp psql -U erp -d erp -v ON_ERROR_STOP=1"
mkdir -p docs/out

wait_batches() {  # ждём, пока Spark обработает свежие CDC-события (2 триггера)
  echo "   ...жду микробатчи Spark"; sleep 40
  docker compose logs spark-cdc 2>/dev/null | grep '\[cdc\] batch' | tail -3
}

echo "== 1. docker compose up -d"
docker compose up -d
until docker compose logs spark-cdc 2>/dev/null | grep -q '\[cdc\] batch'; do sleep 5; done
echo "== 2. initial snapshot Debezium → SCD2 (версия 1 для каждого ключа)"
wait_batches
$TRINO -f /sql/01_history.sql | tee docs/out/01_after_snapshot.txt

for wave in 02_wave_feb 03_wave_mar 04_wave_apr; do
  echo "== 3. изменения в источнике: $wave"
  $PSQL -f /changes/$wave.sql
  wait_batches
done

echo "== 4. история и запросы «на дату»"
$TRINO -f /sql/01_history.sql    | tee docs/out/02_history.txt
$TRINO -f /sql/02_as_of_queries.sql | tee docs/out/03_as_of.txt
$TRINO -f /sql/03_checks.sql     | tee docs/out/04_checks.txt

docker compose logs spark-cdc | grep '\[cdc\]' > docs/out/spark_batches.txt
docker ps --format "table {{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}" | tee docs/docker_ps.txt
docker compose ps -a --format "table {{.Service}}\t{{.State}}\t{{.Status}}" | tee docs/docker_compose_ps.txt
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" | tee docs/docker_stats.txt
