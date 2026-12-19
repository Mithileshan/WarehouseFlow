with source as (
    select * from {{ source('raw', 'raw_payments') }}
),
valid as (
    select
        trim(payment_id) as payment_id,
        trim(order_id) as order_id,
        case when payment_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' then cast(payment_date as timestamptz) end as payment_date,
        cast(amount_cents as numeric) as amount_cents,
        trim(method) as method,
        trim(status) as status,
        ingested_at,
        batch_id
    from source
    where nullif(trim(payment_id), '') is not null
      and nullif(trim(order_id), '') is not null
      and nullif(trim(payment_date), '') is not null
      and nullif(trim(method), '') is not null
      and nullif(trim(status), '') is not null
      and amount_cents ~ '^[0-9]+$'
      and cast(amount_cents as numeric) > 0
),
joined as (
    select v.* from valid v
    join {{ ref('stg_orders') }} o on o.order_id = v.order_id
    where v.payment_date is not null
),
ranked as (
    select *, row_number() over (
        partition by payment_id order by ingested_at desc, batch_id desc
    ) as rn
    from joined
)
select payment_id, order_id, payment_date, amount_cents, method, status, ingested_at, batch_id
from ranked where rn = 1
