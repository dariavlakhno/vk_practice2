-- Волна 2 (март 2026): ещё одна смена владельца, отмена оплаченного заказа, смена сегмента, новый клиент и счёт.
BEGIN;
UPDATE accounts  SET owner_id = 101, updated_at = '2026-03-15 11:00+03' WHERE account_id = 2;
UPDATE accounts  SET status = 'frozen', updated_at = '2026-03-03 09:30+03' WHERE account_id = 6;
UPDATE orders    SET status = 'cancelled', updated_at = '2026-03-02 17:45+03' WHERE order_id = 5003;
UPDATE customers SET segment = 'corporate', updated_at = '2026-03-10 10:00+03' WHERE customer_id = 105;
INSERT INTO customers VALUES
  (107, 'ООО «Юг-Логистик»', '+78630000107', 'log@yug.test', 'Ростов-на-Дону', 'пр. Будённовский, 9', 'sme', '2026-03-12 09:00+03');
INSERT INTO accounts VALUES (8, '40702810000000000008', 107, 'active', 'RUB', '2026-03-12 09:05+03');
INSERT INTO orders   VALUES (5007, 107, 'new', 77000.00, '2026-03-12 10:00+03');
COMMIT;
