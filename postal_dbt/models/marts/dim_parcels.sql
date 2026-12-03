{{ config(materialized='table') }}

with stg_parcels as (
    select * from {{ ref('stg_parcels') }}
)

select
    parcel_id,
    parcel_type,
    case parcel_type
        when 'documents' then 'Документи'
        when 'small_packet' then 'Бандероль'
        when 'parcel' then 'Посилка'
        when 'cargo' then 'Вантаж'
    end as parcel_type_name,
    content_category,
    weight_kg,
    case
        when weight_kg <= 1 then 'до 1 кг'
        when weight_kg <= 5 then '1–5 кг'
        when weight_kg <= 30 then '5–30 кг'
        else 'понад 30 кг'
    end as weight_category,
    declared_value,
    is_value_declared,
    is_fragile
from stg_parcels
