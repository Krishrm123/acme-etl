# Acme ETL

Airflow DAGs and Python ETL pipelines for Acme Financial.

## Jobs

- `pg_to_bq_full.py` — Full table copy from Postgres to BigQuery
- `pg_to_bq_incremental.py` — Incremental sync with hard-delete detection
- `daily_report_generation.py` — Aggregate daily business metrics
- `find_data_contracts.py` — Discover and validate data contracts
