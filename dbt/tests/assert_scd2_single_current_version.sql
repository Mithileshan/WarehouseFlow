-- Every customer must have exactly one current SCD Type 2 version.
select customer_id, sum(case when is_current then 1 else 0 end) as current_versions
from {{ ref('dim_customer') }}
group by 1
having sum(case when is_current then 1 else 0 end) <> 1
