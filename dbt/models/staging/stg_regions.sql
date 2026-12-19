with source as (
    select * from {{ source('raw', 'raw_regions') }}
),
valid as (
    select trim(region_id) as region_id, trim(region_name) as region_name, ingested_at, batch_id
    from source
    where nullif(trim(region_id), '') is not null
      and nullif(trim(region_name), '') is not null
),
ranked as (
    select *, row_number() over (partition by region_id order by ingested_at desc, batch_id desc) as rn
    from valid
)
select region_id, region_name, ingested_at, batch_id
from ranked where rn = 1
