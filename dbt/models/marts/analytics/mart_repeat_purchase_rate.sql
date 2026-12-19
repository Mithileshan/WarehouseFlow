-- Metric: share of purchasing customers with more than one order.
with per_customer as (
    select customer_id, count(*)::numeric as order_count
    from {{ ref('fact_orders') }}
    group by 1
)
select
    count(*)::numeric as purchasing_customers,
    count(*) filter (where order_count > 1)::numeric as repeat_customers,
    round(
        (count(*) filter (where order_count > 1))::numeric / nullif(count(*), 0),
        6
    ) as repeat_purchase_rate
from per_customer
