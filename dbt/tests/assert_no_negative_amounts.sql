select 'negative order total' as failure from {{ ref('fact_orders') }} where order_total_cents < 0
union all
select 'negative payment' from {{ ref('fact_payments') }} where amount_cents <= 0
union all
select 'negative refund' from {{ ref('fact_returns') }} where refund_amount_cents <= 0
