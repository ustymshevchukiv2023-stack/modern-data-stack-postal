{{ config(materialized='table') }}

with stg_post_offices as (
    select * from {{ ref('stg_post_offices') }}
)

select
    post_office_id,
    office_name,
    office_type,
    office_type_name,
    city,
    region,
    address,
    max_weight_kg
from stg_post_offices
