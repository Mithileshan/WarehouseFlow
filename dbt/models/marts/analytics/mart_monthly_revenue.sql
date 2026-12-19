-- Metric: monthly gross revenue, refunds and net revenue derived from the daily mart.
select
    to_char(revenue_date, 'YYYY-MM') as revenue_month,
    sum(gross_revenue_cents)::numeric as gross_revenue_cents,
    sum(refund_cents)::numeric as refund_cents,
    sum(net_revenue_cents)::numeric as net_revenue_cents
from {{ ref('mart_daily_revenue') }}
group by 1
order by 1
