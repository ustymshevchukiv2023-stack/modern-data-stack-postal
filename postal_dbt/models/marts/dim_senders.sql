{{ config(materialized='table') }}

with stg_senders as (
    select * from {{ ref('stg_senders') }}
)

select
    sender_id,
    full_name,
    sender_type,
    case sender_type
        when 'individual' then 'Фізична особа'
        when 'business' then 'Компанія'
    end as sender_type_name,
    email,
    has_email,
    phone,
    city,
    registration_date
from stg_senders
