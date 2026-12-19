with source as (
    select * from {{ source('raw', 'raw_returns') }}
),
valid as (
    select
        trim(return_id) as return_id,
        trim(order_id) as order_id,
        trim(product_id) as product_id,
        case when return_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' then cast(return_date as timestamptz) end as return_date,
        cast(refund_amount_cents as numeric) as refund_amount_cents,
        ingested_at,
        batch_id
    from source
    where nullif(trim(return_id), '') is not null
      and nullif(trim(order_id), '') is not null
      and nullif(trim(product_id), '') is not null
      and nullif(trim(return_date), '') is not null
      and refund_amount_cents ~ '^[0-9]+$'
      and cast(refund_amount_cents as numeric) > 0
),
joined as (
    select v.* from valid v
    join {{ ref('stg_orders') }} o on o.order_id = v.order_id
    join {{ ref('stg_products') }} p on p.product_id = v.product_id
    where v.return_date is not null
),
ranked as (
    select *, row_number() over (
        partition by return_id order by ingested_at desc, batch_id desc
    ) as rn
    from joined
)
select return_id, order_id, product_id, return_date, refund_amount_cents, ingested_at, batch_id
from ranked where rn = 1
