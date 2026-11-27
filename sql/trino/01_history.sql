-- Полная история (SCD2) по каждому справочнику
SELECT customer_id, full_name, city, address, segment, phone, valid_from, valid_to, is_current, src_op
FROM lakehouse.silver.dim_customer ORDER BY customer_id, valid_from;

SELECT account_id, account_no, owner_id, current_owner_id, status, current_status, valid_from, valid_to, is_current
FROM lakehouse.silver.dim_account ORDER BY account_id, valid_from;

SELECT order_id, customer_id, status, amount, valid_from, valid_to, is_current, src_op
FROM lakehouse.silver.dim_order ORDER BY order_id, valid_from;
