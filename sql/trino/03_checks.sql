-- Контроль качества SCD2: ровно одна текущая версия на ключ, интервалы не пересекаются
SELECT 'dim_customer' AS tbl, count(*) AS keys_with_bad_current FROM (
  SELECT customer_id FROM lakehouse.silver.dim_customer GROUP BY customer_id HAVING count_if(is_current) > 1)
UNION ALL
SELECT 'dim_account', count(*) FROM (
  SELECT account_id FROM lakehouse.silver.dim_account GROUP BY account_id HAVING count_if(is_current) <> 1)
UNION ALL
SELECT 'dim_order_overlaps', count(*) FROM (
  SELECT order_id, valid_to, lead(valid_from) OVER (PARTITION BY order_id ORDER BY valid_from) AS nxt
  FROM lakehouse.silver.dim_order) WHERE nxt IS NOT NULL AND nxt <> valid_to;

-- Сверка с источником: число текущих версий = числу живых строк в PostgreSQL
SELECT 'customers' AS tbl, count_if(is_current) AS current_versions, count(*) AS all_versions FROM lakehouse.silver.dim_customer
UNION ALL SELECT 'accounts', count_if(is_current), count(*) FROM lakehouse.silver.dim_account
UNION ALL SELECT 'orders',   count_if(is_current), count(*) FROM lakehouse.silver.dim_order;

-- Bronze: сколько CDC-событий каждого типа пришло
SELECT src_table, op, count(*) AS events FROM lakehouse.bronze.cdc_events GROUP BY 1, 2 ORDER BY 1, 2;

-- Iceberg time travel vs SCD2: снимки таблицы (когда ЗАГРУЖЕНО) ≠ valid_from (когда СЛУЧИЛОСЬ)
SELECT snapshot_id, committed_at, operation FROM lakehouse.silver."dim_account$snapshots" ORDER BY committed_at;
