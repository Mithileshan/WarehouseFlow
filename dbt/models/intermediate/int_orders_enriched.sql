select
    o.order_id,
    o.customer_id,
    o.store_id,
    s.store_name,
    s.region_id,
    r.region_name,
    o.order_date,
    o.status,
    o.order_total_cents,
    o.updated_at,
    o.ingested_at
from {{ ref('stg_orders') }} o
join {{ ref('stg_stores') }} s on s.store_id = o.store_id
join {{ ref('stg_regions') }} r on r.region_id = s.region_id
