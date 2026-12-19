with staging as (
    select count(*) as row_count, coalesce(sum(quantity * unit_price_cents), 0) as total
    from {{ ref('stg_order_items') }}
),
facts as (
    select count(*) as row_count, coalesce(sum(line_total_cents), 0) as total from {{ ref('fact_order_items') }}
)
select 'fact_order_items != stg_order_items' as failure
from staging s join facts f on true
where s.row_count <> f.row_count or s.total <> f.total
