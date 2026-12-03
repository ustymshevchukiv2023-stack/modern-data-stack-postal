{{ config(materialized='table') }}

-- Календар за Кімболом: по рядку на кожен день у роках, коли були відправлення
with bounds as (
    select
        date_trunc('year', min(shipped_at))::date as start_date,
        (date_trunc('year', max(shipped_at)) + interval '1 year - 1 day')::date as end_date
    from {{ ref('stg_shippings') }}
),

days as (
    select generate_series(start_date, end_date, interval '1 day')::date as date_day
    from bounds
)

select
    date_day,
    extract(year from date_day)::int as year,
    extract(quarter from date_day)::int as quarter,
    extract(month from date_day)::int as month,
    (array['Січень', 'Лютий', 'Березень', 'Квітень', 'Травень', 'Червень', 'Липень',
           'Серпень', 'Вересень', 'Жовтень', 'Листопад', 'Грудень'])[extract(month from date_day)::int] as month_name,
    extract(isodow from date_day)::int as day_of_week,
    (array['Пн', 'Вт', 'Ср', 'Чт', 'Пт', 'Сб', 'Нд'])[extract(isodow from date_day)::int] as day_name,
    extract(isodow from date_day) in (6, 7) as is_weekend
from days
