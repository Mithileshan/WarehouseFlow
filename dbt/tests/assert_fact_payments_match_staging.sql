with staging as (
    select count(*) as row_count, coalesce(sum(amount_cents), 0) as total from {{ ref('stg_payments') }}
),
facts as (
    select count(*) as row_count, coalesce(sum(amount_cents), 0) as total from {{ ref('fact_payments') }}
)
select 'fact_payments != stg_payments' as failure
from staging s join facts f on true
where s.row_count <> f.row_count or s.total <> f.total
