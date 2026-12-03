with source as (
    select * from {{ source('raw_postal', 'status_updates') }}
)

select
    update_id,
    shipping_id,
    post_office_id,
    status,
    cast(status_time as timestamp) as status_at,
    nullif(trim(comment), '') as comment,
    comment is not null as has_comment
from source
