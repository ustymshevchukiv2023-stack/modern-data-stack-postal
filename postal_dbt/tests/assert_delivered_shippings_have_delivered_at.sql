-- Кожне відправлення зі статусом delivered повинно мати час отримання з журналу статусів
select shipping_id
from {{ ref('fct_shippings') }}
where current_status = 'delivered'
  and delivered_at is null
