# WarehouseFlow dbt project

Run `dbt build` from this directory with `--profiles-dir .` and the `DB_*` environment variables set. Models are organised into staging, intermediate and marts (dimensions, facts, analytics), with SCD Type 2 handled by the `snap_customers` snapshot.
