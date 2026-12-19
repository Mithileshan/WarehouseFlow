with source as (
    select * from {{ source('raw', 'raw_stores') }}
),
valid as (
    select trim(store_id) as store_id, trim(store_name) as store_name,
           trim(region_id) as region_id, ingested_at, batch_id
    from source
    where nullif(trim(store_id), '') is not null
      and nullif(trim(store_name), '') is not null
      and nullif(trim(region_id), '') is not null
),
joined as (
    select v.* from valid v
    join {{ ref('stg_regions') }} r on r.region_id = v.region_id
),
ranked as (
    select *, row_number() over (partition by store_id order by ingested_at desc, batch_id desc) as rn
    from joined
)
select store_id, store_name, region_id, ingested_at, batch_id
from ranked where rn = 1
