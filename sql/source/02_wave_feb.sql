-- Волна 1 (февраль 2026): переезд, смена владельца счёта, оплаты заказов, правка телефона.
BEGIN;
UPDATE customers SET city = 'Санкт-Петербург', address = 'ул. Садовая, 5', updated_at = '2026-02-05 10:00+03'
 WHERE customer_id = 102;                                          -- переезд  -> SCD2
UPDATE customers SET phone = '+79000000999', updated_at = '2026-02-07 12:00+03'
 WHERE customer_id = 104;                                          -- правка телефона -> SCD1 (без новой версии)
UPDATE accounts  SET owner_id = 105, updated_at = '2026-02-20 15:00+03'
 WHERE account_id = 2;                                             -- смена владельца счёта -> SCD2 (+ Type 6 current_owner)
UPDATE orders SET status = 'paid', updated_at = '2026-02-01 10:00+03' WHERE order_id IN (5001, 5003);
UPDATE orders SET status = 'paid', updated_at = '2026-02-02 14:00+03' WHERE order_id = 5002;
-- в одной транзакции/микробатче два изменения одного ключа: потребитель обязан упорядочить их по LSN
UPDATE orders SET status = 'shipped',   updated_at = '2026-02-10 09:00+03' WHERE order_id = 5001;
UPDATE orders SET status = 'delivered', updated_at = '2026-02-14 18:00+03' WHERE order_id = 5001;
COMMIT;
