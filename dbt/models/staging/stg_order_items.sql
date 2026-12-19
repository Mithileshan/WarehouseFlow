with source as (
    select * from {{ source('raw', 'raw_order_items') }}
),
valid as (
    select
        trim(order_item_id) as order_item_id,
        trim(order_id) as order_id,
        trim(product_id) as product_id,
        cast(quantity as integer) as quantity,
        cast(unit_price_cents as numeric) as unit_price_cents,
        ingested_at,
        batch_id
    from source
    where nullif(trim(order_item_id), '') is not null
      and nullif(trim(order_id), '') is not null
      and nullif(trim(product_id), '') is not null
      and quantity ~ '^[0-9]+$'
      and unit_price_cents ~ '^[0-9]+$'
      and cast(quantity as integer) > 0
),
joined as (
    select v.* from valid v
    join {{ ref('stg_orders') }} o on o.order_id = v.order_id
    join {{ ref('stg_products') }} p on p.product_id = v.product_id
),
ranked as (
    select *, row_number() over (
        partition by order_item_id order by ingested_at desc, batch_id desc
    ) as rn
    from joined
)
select order_item_id, order_id, product_id, quantity, unit_price_cents, ingested_at, batch_id
from ranked where rn = 1
