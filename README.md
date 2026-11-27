# Практическая №2 — вариант 1: CDC → SCD → Lakehouse

PostgreSQL → Debezium → Kafka → Spark Structured Streaming (foreachBatch + MERGE) → Iceberg (MinIO + Lakekeeper) → Trino.

- **Отчёт:** [отчет.md](отчет.md)
- **Схема:** [architecture.drawio](architecture.drawio) (PNG: [architecture.png](architecture.png))
- **Запуск:** `docker compose up -d`, полный прогон с волнами изменений: `bash scripts/demo.sh`
- **Остановить:** `docker compose down` (с удалением данных: `docker compose down -v`)

| Папка | Что внутри |
|---|---|
| `sql/source` | схема ERP + seed, три волны изменений (февраль/март/апрель) |
| `spark` | `cdc_to_scd.py` — Structured Streaming: bronze + SCD2/SCD1/Type 6 |
| `sql/trino` | история, запросы «на дату», проверки качества |
| `scripts` | Debezium-коннектор, warehouse Lakekeeper, setup, demo |
| `trino` | конфиг Trino и каталог Iceberg REST |
| `docs` | `docker ps`, `docker stats`, выводы запросов и микробатчей |

UI: Kafka UI :8085 · Spark UI :4040 · MinIO :9001 · Trino :8080 · Lakekeeper :8181
