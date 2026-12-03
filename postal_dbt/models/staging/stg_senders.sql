with source as (
    select * from {{ source('raw_postal', 'senders') }}
),

deduplicated as (
    -- У сирих даних ~5 % повних дублікатів: залишаємо один рядок на відправника
    select
        *,
        row_number() over (partition by sender_id order by _loaded_at desc) as row_num
    from source
),

renamed_and_cleaned as (
    select
        sender_id,
        trim(full_name) as full_name,
        sender_type,
        phone,
        -- Обробка порожніх email-ів
        coalesce(lower(trim(email)), 'unknown@example.com') as email,
        email is not null as has_email,
        city,
        cast(registration_date as date) as registration_date
    from deduplicated
    where row_num = 1
)

select * from renamed_and_cleaned
