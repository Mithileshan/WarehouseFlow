-- Each fact order must fall inside the validity window of its assigned customer version.
select fo.order_id, dc.customer_id
from {{ ref('fact_orders') }} fo
join {{ ref('dim_customer') }} dc on dc.customer_sk = fo.customer_sk
where not (fo.order_date >= dc.valid_from and fo.order_date < dc.valid_to)
