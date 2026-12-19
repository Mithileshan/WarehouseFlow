-- Metric: units sold and item revenue per product from valid order line items.
select
    dp.product_id,
    dp.product_name,
    dp.category,
    coalesce(sum(foi.quantity), 0)::numeric as units_sold,
    coalesce(sum(foi.line_total_cents), 0)::numeric as item_revenue_cents,
    count(distinct foi.order_id)::numeric as order_count
from {{ ref('dim_product') }} dp
left join {{ ref('fact_order_items') }} foi on foi.product_sk = dp.product_sk
group by 1, 2, 3
