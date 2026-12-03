{{ config(materialized='table') }}

with stg_status_updates as (
    select * from {{ ref('stg_status_updates') }}
),

stg_shippings as (
    select shipping_id from {{ ref('stg_shippings') }}
)

select
    u.update_id,
    u.shipping_id,
    u.post_office_id,
    cast(u.status_at as date) as status_date,
    u.status_at,
    u.status,
    case u.status
        when 'accepted' then 'Прийнято'
        when 'in_transit' then 'У дорозі'
        when 'arrived' then 'Прибуло у відділення'
        when 'delivered' then 'Отримано'
        when 'returned' then 'Повернено'
        when 'lost' then 'Втрачено'
    end as status_name,
    row_number() over (partition by u.shipping_id order by u.status_at) as status_seq,
    round((extract(epoch from (u.status_at - lag(u.status_at) over (
        partition by u.shipping_id order by u.status_at))) / 3600)::numeric, 1) as hours_since_previous,
    u.has_comment,
    u.comment
from stg_status_updates u
-- Лише події існуючих відправлень (Data Integrity)
join stg_shippings s on u.shipping_id = s.shipping_id
