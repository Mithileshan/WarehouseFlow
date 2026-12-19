{{ config(
    materialized='table',
    post_hook=["DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pk_dim_region') THEN ALTER TABLE {{ this }} ADD CONSTRAINT pk_dim_region PRIMARY KEY (region_sk); END IF; END $$;"]
) }}

select
    md5(region_id) as region_sk,
    region_id,
    region_name
from {{ ref('stg_regions') }}
