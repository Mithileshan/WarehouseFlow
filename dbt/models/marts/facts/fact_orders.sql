{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert',
    post_hook=["DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pk_fact_orders') THEN ALTER TABLE {{ this }} ADD CONSTRAINT pk_fact_orders PRIMARY KEY (order_id); END IF; END $$;"]
) }}

-- Grain: one row per order. The customer surrogate key is resolved to the SCD Type 2
-- version valid at the order date so historical orders keep their original attributes.
with source as (
    select
        o.order_id,
        o.customer_id,
        c.customer_sk,
        o.store_id,
        ds.store_sk,
        o.region_id,
        dr.region_sk,
        o.order_date,
        dd.date_key,
        o.order_total_cents,
        o.status,
        o.updated_at,
        o.ingested_at
    from {{ ref('int_orders_enriched') }} o
    join {{ ref('dim_customer') }} c
      on c.customer_id = o.customer_id
     and o.order_date >= c.valid_from
     and o.order_date < c.valid_to
    join {{ ref('dim_store') }} ds on ds.store_id = o.store_id
    join {{ ref('dim_region') }} dr on dr.region_id = o.region_id
    join {{ ref('dim_date') }} dd on dd.full_date = o.order_date::date
    {% if is_incremental() %}
    where o.ingested_at > (select coalesce(max(ingested_at), '1900-01-01'::timestamptz) from {{ this }})
    {% endif %}
)
select * from source
