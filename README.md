# WarehouseFlow - Analytics Data Warehouse

**Status: Planned.** This repository contains the project proposal only. Implementation has not started.

## Objective

Give analysts consistent definitions of revenue and customer activity across reporting periods.

## Proposed technology stack

PostgreSQL, dbt Core, Apache Airflow and Metabase

## Planned architecture

Airflow will schedule source loads into staging tables. dbt models will build an order-line fact table and customer and product dimensions, then expose reporting marts to Metabase.

## Planned features

- Track changes in customer attributes over time.
- Reconcile daily sales totals with source orders.
- Backfill selected dates without duplicating order lines.
