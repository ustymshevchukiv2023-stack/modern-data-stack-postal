-- Перевірка raw-шару DWH. Варіант 24 «Поштова служба».
-- Запуск (bash, macOS/Linux/WSL):  docker exec -i postal_dwh_postgres psql -U admin -d postal_dwh < sql/checks.sql
-- Запуск (PowerShell):             Get-Content sql/checks.sql | docker exec -i postal_dwh_postgres psql -U admin -d postal_dwh
-- Або відкрийте файл у DBeaver / pgAdmin / VS Code.

-- 1. Кількість рядків у кожній таблиці
SELECT 'senders' AS table_name, COUNT(*) AS row_count FROM raw.senders
UNION ALL SELECT 'parcels', COUNT(*) FROM raw.parcels
UNION ALL SELECT 'post_offices', COUNT(*) FROM raw.post_offices
UNION ALL SELECT 'shippings', COUNT(*) FROM raw.shippings
UNION ALL SELECT 'status_updates', COUNT(*) FROM raw.status_updates;

-- 2. «Брудні» дані збережено як є: пропущені email (~10 %)
SELECT COUNT(*) AS total,
       COUNT(*) FILTER (WHERE email IS NULL) AS null_emails,
       ROUND(100.0 * COUNT(*) FILTER (WHERE email IS NULL) / COUNT(*), 1) AS null_pct
FROM raw.senders;

-- 3. Дублікати відправників (~5 %)
SELECT COUNT(*) - COUNT(DISTINCT sender_id) AS duplicate_rows FROM raw.senders;

-- 4. Посилки без оголошеної вартості (~5 %) і зміни статусу без коментаря (~20 %)
SELECT ROUND(100.0 * COUNT(*) FILTER (WHERE declared_value IS NULL) / COUNT(*), 1) AS null_declared_value_pct
FROM raw.parcels;
SELECT ROUND(100.0 * COUNT(*) FILTER (WHERE comment IS NULL) / COUNT(*), 1) AS null_comment_pct
FROM raw.status_updates;

-- 5. Цілісність зв'язків: усі значення мають дорівнювати 0
SELECT
  (SELECT COUNT(*) FROM raw.shippings s
     WHERE NOT EXISTS (SELECT 1 FROM raw.senders d WHERE d.sender_id = s.sender_id))          AS orphan_senders,
  (SELECT COUNT(*) FROM raw.shippings s
     WHERE NOT EXISTS (SELECT 1 FROM raw.parcels p WHERE p.parcel_id = s.parcel_id))          AS orphan_parcels,
  (SELECT COUNT(*) FROM raw.shippings s
     WHERE NOT EXISTS (SELECT 1 FROM raw.post_offices o WHERE o.post_office_id = s.destination_office_id)) AS orphan_offices,
  (SELECT COUNT(*) FROM raw.status_updates u
     WHERE NOT EXISTS (SELECT 1 FROM raw.shippings s WHERE s.shipping_id = u.shipping_id))    AS orphan_shippings;

-- 6. Приклад аналітичного запиту: відправлення та середня вартість за містом відправлення
SELECT o.city,
       COUNT(*) AS shippings,
       ROUND(AVG(s.shipping_cost)::numeric, 2) AS avg_cost_uah
FROM raw.shippings s
JOIN raw.post_offices o ON o.post_office_id = s.origin_office_id
GROUP BY o.city
ORDER BY shippings DESC;
