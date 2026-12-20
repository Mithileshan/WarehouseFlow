# WarehouseFlow data model

## Source entities (synthetic)

| Entity | File format | Natural key | Key fields |
| --- | --- | --- | --- |
| regions | CSV | `region_id` | region_id, region_name |
| stores | CSV | `store_id` | store_id, store_name, region_id |
| customers | CSV | `customer_id` | customer_id, name, email, region_id, segment, updated_at |
| products | JSON | `product_id` | product_id, name, category, unit_price_cents, updated_at |
| orders | CSV | `order_id` | order_id, customer_id, store_id, order_date, status, order_total_cents, updated_at |
| order_items | JSON | `order_item_id` | order_item_id, order_id, product_id, quantity, unit_price_cents |
| payments | CSV | `payment_id` | payment_id, order_id, payment_date, amount_cents, method, status |
| returns | CSV | `return_id` | return_id, order_id, product_id, return_date, refund_amount_cents |

Batches are stored under `<sources>/batch_id=<id>/` with `manifest.json` and one file per entity; JSON entities
represent API-style payloads. `raw.raw_<entity>` mirrors source columns plus `batch_id` and `ingested_at`.

## Schemas

- `raw`: `raw_regions`, `raw_stores`, `raw_customers`, `raw_products`, `raw_orders`, `raw_order_items`,
  `raw_payments`, `raw_returns`.
- `staging` (views): `stg_regions`, `stg_stores`, `stg_customers`, `stg_products`, `stg_orders`,
  `stg_order_items`, `stg_payments`, `stg_returns`.
- `intermediate` (view): `int_orders_enriched`.
- `snapshots`: `snap_customers`.
- `marts`:
  - dimensions: `dim_customer`, `dim_product`, `dim_store`, `dim_region`, `dim_date`;
  - facts: `fact_orders`, `fact_order_items`, `fact_payments`, `fact_returns`;
  - analytics: `mart_daily_revenue`, `mart_monthly_revenue`, `mart_average_order_value`,
    `mart_repeat_purchase_rate`, `mart_product_performance`, `mart_regional_sales`,
    `mart_customer_cohorts`, `mart_customer_retention`.

## Staging validity rules (enforced in SQL)

- Regions/stores: non-blank keys, trimmed names, valid region references for stores.
- Customers: non-blank fields, email trimmed and lowercased, timestamp format, valid region; deduped by
  `updated_at desc, ingested_at desc, batch_id desc`. Invalid rows (e.g. empty email, missing region) are rejected.
- Products: non-blank fields, non-negative integer price, timestamp format; deduped by
  `updated_at desc, ingested_at desc, batch_id desc`.
- Orders: non-blank fields, non-negative integer total (regex `^[0-9]+$`), timestamps, existing customer and
  store; deduped by updated_at/ingested_at/batch_id. Negative totals and invalid keys are rejected.
- Order items: positive integer quantity, non-negative integer price, existing order and product; deduped by
  latest `ingested_at desc, batch_id desc`.
- Payments: positive integer amount, timestamp, valid fields, existing order; deduped by latest ingestion.
- Returns: positive integer refund, timestamp, valid fields, existing order and product; deduped by latest ingestion.

Note: `order_total_cents` validity accepts 0 (non-negative) while items/payments require quantity/amount > 0.

## SCD Type 2 customer dimension

`snap_customers` dbt snapshot (`unique_key=customer_id`, `strategy=timestamp`, `updated_at=updated_at`) records
each changed customer attribute set with `dbt_valid_from`/`dbt_valid_to`. `dim_customer` maps
`dbt_scd_id → customer_sk`, `dbt_valid_from → valid_from`, `coalesce(dbt_valid_to, '9999-12-31') → valid_to`,
`is_current`. Primary key added by post-hook.

First run (initial-001): 31 current customers. With incremental updates to c001, c002 and new c031: 33 versions
(31 current) — c001 and c002 retain one historical version from 2026-01-01 and gain a current version from
2026-02-01. `fact_orders` joins the version valid at `order_date`; historical January orders keep the old
surrogate key while February orders use the new versions.

## Incremental facts

All four facts are `materialized='incremental'`, `incremental_strategy='delete+insert'`, `unique_key` = primary
key, primary key constraint added once via post-hook. Watermark filter:
`ingested_at > (select coalesce(max(ingested_at), '1900-01-01') from this)`. Because each batch is loaded in its
own transaction with a newer `ingested_at`, new and corrected rows are picked up while prior facts remain.
A globally corrected dimension does not retroactively update existing fact rows unless the fact rows are
reprocessed; backfill of a batch re-runs staging, snapshot and marts.

## Analytical marts

| Mart | Grain | Definition highlights |
| --- | --- | --- |
| `mart_daily_revenue` | date | captured payment amounts (`status='captured'`) as gross, returns refund as refund, gross − refund = net |
| `mart_monthly_revenue` | month | sum of daily revenue by month |
| `mart_average_order_value` | single row | order count, total order value, AOV in cents rounded half up to 2 decimals |
| `mart_repeat_purchase_rate` | single row | purchasing customers, customers with >1 order, repeat rate to 6 decimals |
| `mart_product_performance` | product | units sold, item revenue (`quantity × unit_price`), distinct orders |
| `mart_regional_sales` | region | orders, order value, gross revenue, refunds, net revenue from store region |
| `mart_customer_cohorts` | first-order month | cohort size, repeat customers, total orders, total value, AOV |
| `mart_customer_retention` | cohort month × month offset | active customers, cohort size, retention rate |

## Acceptance reference values (seed batches initial-001 42 and incremental-002 43)

- Staged counts: regions 4, stores 5, customers 31, products 13, orders 61, order_items 122, payments 61,
  returns 10.
- Facts: orders 61 / 267,700 cents; order_items 122 / 267,700; payments 61 / 267,700; returns 10 / 23,200.
- Snapshot: 33 versions, 31 current customers.
- Monthly revenue: 2026-01 gross 172,000, refund 11,400, net 160,600; 2026-02 gross 95,700, refund 11,800,
  net 83,900 (all cents).
