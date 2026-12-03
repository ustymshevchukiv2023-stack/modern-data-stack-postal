with source as (
    select * from {{ source('raw_postal', 'parcels') }}
),

cleaned as (
    select
        parcel_id,
        parcel_type,
        content_category,
        cast(weight_kg as numeric(10, 2)) as weight_kg,
        -- «Ціна» посилки — оголошена вартість: NULL і від'ємні значення замінюємо на 0
        {{ non_negative_amount('declared_value') }} as declared_value,
        coalesce(declared_value, 0) > 0 as is_value_declared,
        is_fragile
    from source
)

select * from cleaned
