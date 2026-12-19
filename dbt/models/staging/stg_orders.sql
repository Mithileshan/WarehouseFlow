with source as (
    select * from {{ source('raw', 'raw_orders') }}
),
valid as (
    select
        trim(order_id) as order_id,
        trim(customer_id) as customer_id,
        trim(store_id) as store_id,
        case when order_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' then cast(order_date as timestamptz) end as order_date,
        trim(status) as status,
        cast(order_total_cents as numeric) as order_total_cents,
        case when updated_at ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' then cast(updated_at as timestamptz) end as updated_at,
        ingested_at,
        batch_id
    from source
    where nullif(trim(order_id), '') is not null
      and nullif(trim(customer_id), '') is not null
      and nullif(trim(store_id), '') is not null
      and nullif(trim(order_date), '') is not null
      and nullif(trim(status), '') is not null
      and order_total_cents ~ '^[0-9]+$'
      and nullif(trim(updated_at), '') is not null
),
joined as (
    select v.* from valid v
    join {{ ref('stg_customers') }} c on c.customer_id = v.customer_id
    join {{ ref('stg_stores') }} s on s.store_id = v.store_id
    where v.order_date is not null and v.updated_at is not null
),
ranked as (
    select *, row_number() over (
        partition by order_id order by updated_at desc, ingested_at desc, batch_id desc
    ) as rn
    from joined
)
select order_id, customer_id, store_id, order_date, status, order_total_cents, updated_at, ingested_at, batch_id
from ranked where rn = 1
