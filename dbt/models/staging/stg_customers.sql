with source as (
    select * from {{ source('raw', 'raw_customers') }}
),
valid as (
    select
        trim(customer_id) as customer_id,
        trim(name) as name,
        lower(trim(email)) as email,
        trim(region_id) as region_id,
        trim(segment) as segment,
        case when updated_at ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' then cast(updated_at as timestamptz) end as updated_at,
        ingested_at,
        batch_id
    from source
    where nullif(trim(customer_id), '') is not null
      and nullif(trim(name), '') is not null
      and nullif(trim(email), '') is not null
      and nullif(trim(region_id), '') is not null
      and nullif(trim(segment), '') is not null
      and nullif(trim(updated_at), '') is not null
),
joined as (
    select v.* from valid v
    join {{ ref('stg_regions') }} r on r.region_id = v.region_id
    where v.updated_at is not null
),
ranked as (
    select *, row_number() over (
        partition by customer_id order by updated_at desc, ingested_at desc, batch_id desc
    ) as rn
    from joined
)
select customer_id, name, email, region_id, segment, updated_at, ingested_at, batch_id
from ranked where rn = 1
