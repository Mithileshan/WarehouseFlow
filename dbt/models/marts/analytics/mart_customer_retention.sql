-- Metric: cohort retention by month offset (0 = first-order month).
with first_orders as (
    select customer_id, date_trunc('month', min(order_date))::date as cohort_month
    from {{ ref('fact_orders') }}
    group by 1
),
customer_orders as (
    select
        fo.customer_id,
        date_trunc('month', fo.order_date)::date as order_month,
        f.cohort_month
    from {{ ref('fact_orders') }} fo
    join first_orders f on f.customer_id = fo.customer_id
),
cohort_sizes as (
    select cohort_month, count(distinct customer_id)::numeric as cohort_size
    from first_orders
    group by 1
),
activity as (
    select
        cohort_month,
        ((extract(year from order_month) * 12 + extract(month from order_month))
         - (extract(year from cohort_month) * 12 + extract(month from cohort_month)))::int as month_offset,
        count(distinct customer_id)::numeric as active_customers
    from customer_orders
    group by 1, 2
)
select
    to_char(a.cohort_month, 'YYYY-MM') as cohort_month,
    a.month_offset,
    a.active_customers,
    cs.cohort_size,
    round(a.active_customers / cs.cohort_size, 6) as retention_rate
from activity a
join cohort_sizes cs on cs.cohort_month = a.cohort_month
order by 1, 2
