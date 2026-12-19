{{ config(
    materialized='incremental',
    unique_key='order_item_id',
    incremental_strategy='delete+insert',
    post_hook=["DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pk_fact_order_items') THEN ALTER TABLE {{ this }} ADD CONSTRAINT pk_fact_order_items PRIMARY KEY (order_item_id); END IF; END $$;"]
) }}

-- Grain: one row per order_item_id.
with source as (
    select
        i.order_item_id,
        i.order_id,
        i.product_id,
        dp.product_sk,
        fo.customer_sk,
        fo.store_sk,
        fo.region_sk,
        fo.date_key,
        i.quantity,
        i.unit_price_cents,
        (i.quantity * i.unit_price_cents)::numeric as line_total_cents,
        i.ingested_at
    from {{ ref('stg_order_items') }} i
    join {{ ref('fact_orders') }} fo on fo.order_id = i.order_id
    join {{ ref('dim_product') }} dp on dp.product_id = i.product_id
    {% if is_incremental() %}
    where i.ingested_at > (select coalesce(max(ingested_at), '1900-01-01'::timestamptz) from {{ this }})
    {% endif %}
)
select * from source
