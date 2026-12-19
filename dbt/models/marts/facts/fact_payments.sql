{{ config(
    materialized='incremental',
    unique_key='payment_id',
    incremental_strategy='delete+insert',
    post_hook=["DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pk_fact_payments') THEN ALTER TABLE {{ this }} ADD CONSTRAINT pk_fact_payments PRIMARY KEY (payment_id); END IF; END $$;"]
) }}

-- Grain: one row per payment_id.
with source as (
    select
        p.payment_id,
        p.order_id,
        fo.customer_sk,
        fo.store_sk,
        fo.region_id,
        fo.region_sk,
        p.payment_date,
        dd.date_key,
        p.amount_cents,
        p.method,
        p.status,
        p.ingested_at
    from {{ ref('stg_payments') }} p
    join {{ ref('fact_orders') }} fo on fo.order_id = p.order_id
    join {{ ref('dim_date') }} dd on dd.full_date = p.payment_date::date
    {% if is_incremental() %}
    where p.ingested_at > (select coalesce(max(ingested_at), '1900-01-01'::timestamptz) from {{ this }})
    {% endif %}
)
select * from source
