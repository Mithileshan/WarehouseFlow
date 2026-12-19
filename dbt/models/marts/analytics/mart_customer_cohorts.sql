-- Metric: customers grouped by first-order month (cohort), with repeat customers and order value.
with first_orders as (
    select customer_id, date_trunc('month', min(order_date))::date as cohort_month
    from {{ ref('fact_orders') }}
    group by 1
),
orders as (
    select
        fo.customer_id,
        to_char(date_trunc('month', fo.order_date), 'YYYY-MM') as order_month,
        to_char(f.cohort_month, 'YYYY-MM') as cohort_month,
        fo.order_total_cents
    from {{ ref('fact_orders') }} fo
    join first_orders f on f.customer_id = fo.customer_id
)
select
    cohort_month,
    count(distinct customer_id)::numeric as cohort_size,
    count(distinct customer_id) filter (where order_month > cohort_month)::numeric as repeat_customers,
    count(*)::numeric as total_orders,
    sum(order_total_cents)::numeric as total_order_value_cents,
    round(sum(order_total_cents)::numeric / nullif(count(*), 0), 2) as avg_order_value_cents
from orders
group by 1
order by 1
