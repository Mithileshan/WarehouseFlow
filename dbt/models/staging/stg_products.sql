with source as (
    select * from {{ source('raw', 'raw_products') }}
),
valid as (
    select
        trim(product_id) as product_id,
        trim(name) as name,
        trim(category) as category,
        cast(unit_price_cents as numeric) as unit_price_cents,
        case when updated_at ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' then cast(updated_at as timestamptz) end as updated_at,
        ingested_at,
        batch_id
    from source
    where nullif(trim(product_id), '') is not null
      and nullif(trim(name), '') is not null
      and nullif(trim(category), '') is not null
      and unit_price_cents ~ '^[0-9]+$'
      and nullif(trim(updated_at), '') is not null
),
ranked as (
    select *, row_number() over (
        partition by product_id order by updated_at desc, ingested_at desc, batch_id desc
    ) as rn
    from valid
    where updated_at is not null
)
select product_id, name, category, unit_price_cents, updated_at, ingested_at, batch_id
from ranked where rn = 1
