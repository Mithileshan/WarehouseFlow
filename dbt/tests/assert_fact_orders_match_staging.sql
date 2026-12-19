with staging as (
    select count(*) as row_count, coalesce(sum(order_total_cents), 0) as total from {{ ref('stg_orders') }}
),
facts as (
    select count(*) as row_count, coalesce(sum(order_total_cents), 0) as total from {{ ref('fact_orders') }}
)
select 'fact_orders != stg_orders' as failure
from staging s join facts f on true
where s.row_count <> f.row_count or s.total <> f.total
