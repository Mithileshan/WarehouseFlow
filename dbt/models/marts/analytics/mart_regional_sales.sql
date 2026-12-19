-- Metric: order value, gross revenue and refunds per store region.
with orders as (
    select region_id, count(*)::numeric as orders, sum(order_total_cents)::numeric as order_value_cents
    from {{ ref('fact_orders') }}
    group by 1
),
payments as (
    select region_id, sum(amount_cents)::numeric as gross_revenue_cents
    from {{ ref('fact_payments') }}
    where status = 'captured'
    group by 1
),
refunds as (
    select region_id, sum(refund_amount_cents)::numeric as refund_cents
    from {{ ref('fact_returns') }}
    group by 1
)
select
    r.region_id,
    r.region_name,
    coalesce(o.orders, 0)::numeric as orders,
    coalesce(o.order_value_cents, 0)::numeric as order_value_cents,
    coalesce(p.gross_revenue_cents, 0)::numeric as gross_revenue_cents,
    coalesce(f.refund_cents, 0)::numeric as refund_cents,
    (coalesce(p.gross_revenue_cents, 0) - coalesce(f.refund_cents, 0))::numeric as net_revenue_cents
from {{ ref('dim_region') }} r
left join orders o on o.region_id = r.region_id
left join payments p on p.region_id = r.region_id
left join refunds f on f.region_id = r.region_id
