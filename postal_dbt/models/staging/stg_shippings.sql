with source as (
    select * from {{ source('raw_postal', 'shippings') }}
)

select
    shipping_id,
    parcel_id,
    sender_id,
    origin_office_id,
    destination_office_id,
    cast(shipping_date as timestamp) as shipped_at,
    delivery_type,
    payment_method,
    {{ non_negative_amount('shipping_cost') }} as shipping_cost,
    current_status
from source
