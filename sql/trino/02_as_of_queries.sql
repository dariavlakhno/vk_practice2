-- Q1. Кто был владельцем счёта на 1 марта 2026 (и кто владеет сейчас — Type 6)
SELECT a.account_no, a.owner_id AS owner_on_2026_03_01, c.full_name AS owner_name_then,
       a.current_owner_id AS owner_now
FROM lakehouse.silver.dim_account a
JOIN lakehouse.silver.dim_customer c
  ON c.customer_id = a.owner_id
 AND TIMESTAMP '2026-03-01 00:00:00 Europe/Moscow' >= c.valid_from
 AND TIMESTAMP '2026-03-01 00:00:00 Europe/Moscow' <  c.valid_to
WHERE TIMESTAMP '2026-03-01 00:00:00 Europe/Moscow' >= a.valid_from
  AND TIMESTAMP '2026-03-01 00:00:00 Europe/Moscow' <  a.valid_to
ORDER BY a.account_no;

-- Q2. Какой статус был у заказа до отмены
SELECT order_id, status_before_cancel, cancelled_at
FROM (
  SELECT order_id, status, valid_from AS cancelled_at,
         lag(status) OVER (PARTITION BY order_id ORDER BY valid_from) AS status_before_cancel
  FROM lakehouse.silver.dim_order)
WHERE status = 'cancelled';

-- Q3. Где жил клиент 102 на разные даты (переезды)
SELECT d.as_of, c.city, c.address
FROM (VALUES DATE '2026-01-20', DATE '2026-03-01', DATE '2026-05-01') AS d(as_of)
JOIN lakehouse.silver.dim_customer c
  ON c.customer_id = 102
 AND CAST(d.as_of AS TIMESTAMP(6) WITH TIME ZONE) >= c.valid_from
 AND CAST(d.as_of AS TIMESTAMP(6) WITH TIME ZONE) <  c.valid_to
ORDER BY d.as_of;

-- Q4. Отчёт бухгалтерии: оборот заказов по городу клиента НА МОМЕНТ заказа (point-in-time join), а не по текущему
SELECT c.city AS city_at_order_time, count(*) AS orders, sum(o.amount) AS amount
FROM lakehouse.silver.dim_order o
JOIN lakehouse.silver.dim_customer c
  ON c.customer_id = o.customer_id AND o.valid_from >= c.valid_from AND o.valid_from < c.valid_to
WHERE o.src_op IN ('r', 'c')            -- версия «создание заказа»
GROUP BY c.city ORDER BY amount DESC;
