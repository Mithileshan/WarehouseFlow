-- Metric: average order value over all valid orders (order_total_cents / order count).
select
    count(*)::numeric as order_count,
    coalesce(sum(order_total_cents), 0)::numeric as total_order_value_cents,
    round(coalesce(avg(order_total_cents), 0)::numeric, 2) as average_order_value_cents
from {{ ref('fact_orders') }}
