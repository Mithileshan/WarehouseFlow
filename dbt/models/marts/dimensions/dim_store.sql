{{ config(
    materialized='table',
    post_hook=["DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pk_dim_store') THEN ALTER TABLE {{ this }} ADD CONSTRAINT pk_dim_store PRIMARY KEY (store_sk); END IF; END $$;"]
) }}

select
    md5(s.store_id) as store_sk,
    s.store_id,
    s.store_name,
    s.region_id,
    r.region_sk
from {{ ref('stg_stores') }} s
join {{ ref('dim_region') }} r on r.region_id = s.region_id
