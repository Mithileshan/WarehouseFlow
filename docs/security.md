# WarehouseFlow security considerations

## Trust boundary

WarehouseFlow is a local demonstration project built from synthetic data. Compose publishes PostgreSQL
(127.0.0.1:15433), Airflow (127.0.0.1:18080) and the Streamlit dashboard (127.0.0.1:18502) on loopback.
Demonstration credentials live in Compose and `.env.example` only:
`warehouse`/`warehouse` database user, `admin`/`warehouse-admin-2026` Airflow administrator.
`.env` is gitignored. No real company data, cloud accounts or API keys are used.

## Implemented controls

- Airflow REST API uses basic auth backed by the local Airflow metadata database; scripts send credentials from
  environment variables (`AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`) with demonstration defaults.
- SQL in loader, reconciliation and dashboard uses psycopg2 parameters and fixed identifier names; no user input
  is interpolated into SQL identifiers.
- Source generators are deterministic seeded synthetic generators; no PII or real customer data is produced.
  Emails use `.test` domains.
- Dependencies pinned in `requirements.txt`, Airflow image `apache/airflow:2.10.5-python3.11`,
  `postgres:17-alpine`, dbt-core 1.9.2, dbt-postgres 1.9.1, Streamlit 1.41.1, pandas 2.2.3,
  psycopg2-binary 2.9.10.
- Read-only dashboard: queries marts only.
- Container logs on CI failure do not print credentials because credentials are passed through environment
  variables and scripts do not log them.

## Not implemented / limitations

- Dashboard has no authentication; intended for local use only.
- TLS is not configured.
- Dependency and container vulnerability scanning (`pip-audit`, `trivy`) are not configured. Add before shared
  deployment.
- Airflow admin password is a simple demonstration value shared in compose; replace it for any non-local use.
- No secrets manager/rotation; local environment variables only.
- Airflow scheduler and webserver share the same local metadata DB; no RBAC customization beyond default roles.
