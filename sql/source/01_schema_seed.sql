-- Операционная БД (ERP) оптовой компании «Северный ветер».
-- Три справочника, которые постоянно меняются:
--   customers — контрагенты: переезды (город/адрес), смена сегмента, правки контактов;
--   accounts  — расчётные счета: смена владельца, заморозка/закрытие;
--   orders    — заказы: жизненный цикл статуса new → paid → shipped → delivered / cancelled.
-- updated_at — бизнес-время изменения (его выставляет приложение), используется как valid_from.

CREATE TABLE customers (
    customer_id INT PRIMARY KEY,
    full_name   TEXT        NOT NULL,
    phone       TEXT,
    email       TEXT,
    city        TEXT        NOT NULL,
    address     TEXT        NOT NULL,
    segment     TEXT        NOT NULL,          -- retail / sme / corporate
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE accounts (
    account_id  INT PRIMARY KEY,
    account_no  TEXT        NOT NULL UNIQUE,
    owner_id    INT         NOT NULL REFERENCES customers,
    status      TEXT        NOT NULL,          -- active / frozen / closed
    currency    TEXT        NOT NULL DEFAULT 'RUB',
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    order_id    INT PRIMARY KEY,
    customer_id INT           NOT NULL REFERENCES customers,
    status      TEXT          NOT NULL,        -- new / paid / shipped / delivered / cancelled
    amount      NUMERIC(12,2) NOT NULL,
    updated_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- Потребитель НЕ полагается на before-образ (сравнивает с текущей версией в Lakehouse),
-- поэтому достаточно REPLICA IDENTITY DEFAULT. Для удалений в before придёт только PK — нам хватает.

INSERT INTO customers VALUES
  (101, 'ООО «Альфа-Снаб»',     '+74950000101', 'info@alfa.test',   'Москва',          'ул. Тверская, 1',       'corporate', '2026-01-10 09:00+03'),
  (102, 'ИП Петров',            '+74950000102', 'petrov@ip.test',   'Москва',          'ул. Ленина, 15',        'sme',       '2026-01-10 09:00+03'),
  (103, 'ООО «Балтика-Опт»',    '+78120000103', 'opt@baltika.test', 'Санкт-Петербург', 'Невский пр., 20',       'corporate', '2026-01-10 09:00+03'),
  (104, 'Иванова А. С.',        '+79000000104', 'ivanova@mail.test','Казань',          'ул. Баумана, 7',        'retail',    '2026-01-10 09:00+03'),
  (105, 'ООО «Вектор»',         '+73430000105', 'hello@vector.test','Екатеринбург',    'ул. Малышева, 33',      'sme',       '2026-01-10 09:00+03'),
  (106, 'АО «Северсталь-Трейд»','+78200000106', 'trade@sst.test',   'Череповец',       'ул. Мира, 30',          'corporate', '2026-01-10 09:00+03');

INSERT INTO accounts VALUES
  (1, '40702810000000000001', 101, 'active', 'RUB', '2026-01-10 09:00+03'),
  (2, '40702810000000000002', 102, 'active', 'RUB', '2026-01-10 09:00+03'),
  (3, '40702810000000000003', 103, 'active', 'RUB', '2026-01-10 09:00+03'),
  (4, '40702840000000000004', 103, 'active', 'USD', '2026-01-10 09:00+03'),
  (5, '40817810000000000005', 104, 'active', 'RUB', '2026-01-10 09:00+03'),
  (6, '40702810000000000006', 105, 'active', 'RUB', '2026-01-10 09:00+03'),
  (7, '40702810000000000007', 106, 'active', 'RUB', '2026-01-10 09:00+03');

INSERT INTO orders VALUES
  (5001, 101, 'new', 125000.00, '2026-01-12 10:00+03'),
  (5002, 102, 'new',  18400.50, '2026-01-12 11:30+03'),
  (5003, 103, 'new', 990000.00, '2026-01-13 09:15+03'),
  (5004, 104, 'new',   4200.00, '2026-01-14 16:40+03'),
  (5005, 105, 'new',  56300.00, '2026-01-15 12:00+03'),
  (5006, 106, 'new', 310000.00, '2026-01-15 13:20+03');
