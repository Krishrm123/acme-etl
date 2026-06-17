"""
Full table copy from Acme Postgres to BigQuery.
Runs nightly for dimension tables that need full refresh.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from lib.loaders.bigquery import BigQueryLoader
from lib.connectors.postgres import PostgresConnector

default_args = {
    "owner": "data-eng",
    "depends_on_past": False,
    "email_on_failure": True,           
    "email": ["data-alerts@acme-financial.com"],
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),  # FIX: prevents hung tasks
}

TABLES = [
    "users", "accounts", "payment_methods", "securities",
    "partner_banks", "fee_schedules", "product_catalog",
    "tier_definitions", "referral_codes",
]


def copy_table(table_name: str, **kwargs):
    """
    Full table copy from Postgres → BigQuery (WRITE_TRUNCATE).

    FIX: Added structured logging so each table's row count is visible
    in Airflow logs and can be monitored for unexpected drops.
    """
    import logging
    logger = logging.getLogger(__name__)

    pg = PostgresConnector(schema="app")
    bq = BigQueryLoader(dataset="acme_raw")

    logger.info("Starting full copy for table: %s", table_name)
    df = pg.read_table(table_name)
    logger.info("Read %d rows from app.%s", len(df), table_name)

    if len(df) == 0:
        # Warn loudly — empty dimension table is almost always wrong
        logger.warning(
            "WARNING: %s returned 0 rows — skipping write to avoid "
            "truncating BigQuery table with empty data", table_name
        )
        return f"SKIPPED {table_name} — source returned 0 rows"

    bq.write_table(table_name, df, write_disposition="WRITE_TRUNCATE")
    logger.info("Successfully wrote %d rows to acme_raw.%s", len(df), table_name)

    return f"Copied {len(df)} rows from app.{table_name}"


# FIX: max_active_tasks=3 prevents all 9 tables running simultaneously
# Original had no limit caused connection pool exhaustion on Postgres
with DAG(
    "pg_to_bq_full_copy",
    default_args=default_args,
    description="Full table copy from Postgres → BigQuery (nightly)",
    schedule_interval="0 2 * * *",   # 2 AM daily
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_tasks=3,   # FIX: was missing — max 3 tables copy at once
    tags=["etl", "postgres", "bigquery"],
) as dag:

    for table in TABLES:
        PythonOperator(
            task_id=f"copy_{table}",
            python_callable=copy_table,
            op_kwargs={"table_name": table},
        )
