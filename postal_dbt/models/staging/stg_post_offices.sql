with source as (
    select * from {{ source('raw_postal', 'post_offices') }}
)

select
    post_office_id,
    office_name,
    office_type,
    case office_type
        when 'branch' then 'Відділення'
        when 'parcel_locker' then 'Поштомат'
        when 'sorting_center' then 'Сортувальний центр'
    end as office_type_name,
    city,
    region,
    address,
    max_weight_kg
from source
