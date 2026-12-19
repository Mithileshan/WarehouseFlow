{{ config(
    materialized='incremental',
    unique_key='return_id',
    incremental_strategy='delete+insert',
    post_hook=["DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pk_fact_returns') THEN ALTER TABLE {{ this }} ADD CONSTRAINT pk_fact_returns PRIMARY KEY (return_id); END IF; END $$;"]
) }}

-- Grain: one row per return_id.
with source as (
    select
        r.return_id,
        r.order_id,
        r.product_id,
        dp.product_sk,
        fo.customer_sk,
        fo.store_sk,
        fo.region_id,
        fo.region_sk,
        r.return_date,
        dd.date_key,
        r.refund_amount_cents,
        r.ingested_at
    from {{ ref('stg_returns') }} r
    join {{ ref('fact_orders') }} fo on fo.order_id = r.order_id
    join {{ ref('dim_product') }} dp on dp.product_id = r.product_id
    join {{ ref('dim_date') }} dd on dd.full_date = r.return_date::date
    {% if is_incremental() %}
    where r.ingested_at > (select coalesce(max(ingested_at), '1900-01-01'::timestamptz) from {{ this }})
    {% endif %}
)
select * from source
