{{ config(
    materialized='table',
    post_hook=["DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pk_dim_customer') THEN ALTER TABLE {{ this }} ADD CONSTRAINT pk_dim_customer PRIMARY KEY (customer_sk); END IF; END $$;"]
) }}

select
    dbt_scd_id as customer_sk,
    customer_id,
    name,
    email,
    region_id,
    segment,
    dbt_valid_from as valid_from,
    coalesce(dbt_valid_to, '9999-12-31T00:00:00Z'::timestamptz) as valid_to,
    (dbt_valid_to is null) as is_current
from {{ ref('snap_customers') }}
