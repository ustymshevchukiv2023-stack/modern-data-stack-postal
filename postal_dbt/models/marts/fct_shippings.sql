{{ config(materialized='table') }}

with stg_shippings as (
    select * from {{ ref('stg_shippings') }}
),

stg_senders as (
    select * from {{ ref('stg_senders') }}
),

stg_parcels as (
    select * from {{ ref('stg_parcels') }}
),

status_times as (
    -- Ключові моменти доставки з журналу змін статусів
    select
        shipping_id,
        min(status_at) filter (where status = 'arrived') as arrived_at,
        min(status_at) filter (where status = 'delivered') as delivered_at,
        count(*) as status_updates_count
    from {{ ref('stg_status_updates') }}
    group by shipping_id
)

select
    s.shipping_id,
    s.sender_id,
    s.parcel_id,
    s.origin_office_id,
    s.destination_office_id,
    cast(s.shipped_at as date) as shipping_date,
    s.shipped_at,
    t.arrived_at,
    t.delivered_at,
    round((extract(epoch from (t.delivered_at - s.shipped_at)) / 3600)::numeric, 1) as delivery_hours,
    s.delivery_type,
    s.payment_method,
    s.current_status,
    t.status_updates_count,
    p.weight_kg,
    p.declared_value,
    s.shipping_cost,
    -- Комісія за оголошену вартість — 0,5 %
    round(p.declared_value * 0.005, 2) as insurance_fee,
    -- Загальна сума до сплати: тариф доставки + комісія
    s.shipping_cost + round(p.declared_value * 0.005, 2) as total_amount
from stg_shippings s
-- Беремо лише відправлення з наявними відправниками й посилками (Data Integrity)
join stg_senders u on s.sender_id = u.sender_id
join stg_parcels p on s.parcel_id = p.parcel_id
left join status_times t on s.shipping_id = t.shipping_id
