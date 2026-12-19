-- Metric: daily gross revenue (captured payments) less refunds = net revenue.
with payments as (
    select payment_date::date as revenue_date, sum(amount_cents)::numeric as gross_revenue_cents
    from {{ ref('fact_payments') }}
    where status = 'captured'
    group by 1
),
refunds as (
    select return_date::date as revenue_date, sum(refund_amount_cents)::numeric as refund_cents
    from {{ ref('fact_returns') }}
    group by 1
),
dates as (
    select revenue_date from payments
    union
    select revenue_date from refunds
)
select
    d.revenue_date,
    coalesce(p.gross_revenue_cents, 0)::numeric as gross_revenue_cents,
    coalesce(r.refund_cents, 0)::numeric as refund_cents,
    (coalesce(p.gross_revenue_cents, 0) - coalesce(r.refund_cents, 0))::numeric as net_revenue_cents
from dates d
left join payments p on p.revenue_date = d.revenue_date
left join refunds r on r.revenue_date = d.revenue_date
