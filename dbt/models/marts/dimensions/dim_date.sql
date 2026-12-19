{{ config(
    materialized='table',
    post_hook=["DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pk_dim_date') THEN ALTER TABLE {{ this }} ADD CONSTRAINT pk_dim_date PRIMARY KEY (date_key); END IF; END $$;"]
) }}

with all_dates as (
    select order_date::date as calendar_date from {{ ref('stg_orders') }}
    union
    select payment_date::date from {{ ref('stg_payments') }}
    union
    select return_date::date from {{ ref('stg_returns') }}
)
select
    to_char(calendar_date, 'YYYYMMDD')::int as date_key,
    calendar_date as full_date,
    extract(year from calendar_date)::int as year,
    extract(month from calendar_date)::int as month,
    extract(day from calendar_date)::int as day,
    extract(quarter from calendar_date)::int as quarter,
    to_char(calendar_date, 'YYYY-MM') as year_month
from all_dates
