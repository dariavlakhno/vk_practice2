-- Волна 3 (апрель 2026): закрытие счёта, повторный переезд, удаление ошибочного заказа, правка e-mail.
BEGIN;
UPDATE accounts  SET status = 'closed', updated_at = '2026-04-01 10:00+03' WHERE account_id = 6;
UPDATE customers SET city = 'Москва', address = 'Ленинградский пр., 80', updated_at = '2026-04-03 12:00+03'
 WHERE customer_id = 102;                                          -- вернулся в Москву -> 3-я версия
UPDATE customers SET email = 'office@alfa.test', updated_at = '2026-04-04 09:00+03' WHERE customer_id = 101;
DELETE FROM orders WHERE order_id = 5004;                          -- hard delete -> закрываем версию
UPDATE orders SET status = 'paid',    updated_at = '2026-04-02 10:00+03' WHERE order_id = 5007;
UPDATE orders SET status = 'shipped', updated_at = '2026-04-05 10:00+03' WHERE order_id = 5007;
COMMIT;
