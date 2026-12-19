{{ config(
    materialized='table',
    post_hook=["DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pk_dim_product') THEN ALTER TABLE {{ this }} ADD CONSTRAINT pk_dim_product PRIMARY KEY (product_sk); END IF; END $$;"]
) }}

select
    md5(product_id) as product_sk,
    product_id,
    name as product_name,
    category,
    unit_price_cents as current_unit_price_cents
from {{ ref('stg_products') }}
