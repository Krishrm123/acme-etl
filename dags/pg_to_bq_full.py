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
}

TABLES = [
    "users", "accounts", "payment_methods", "securities",
    "partner_banks", "fee_schedules", "product_catalog",
    "tier_definitions", "referral_codes",
]

def copy_table(table_name: str, **kwargs):
    pg = PostgresConnector(schema="app")
    bq = BigQueryLoader(dataset="acme_raw")
    
    df = pg.read_table(table_name)
    bq.write_table(table_name, df, write_disposition="WRITE_TRUNCATE")
    
    return f"Copied {len(df)} rows from app.{table_name}"

with DAG(
    "pg_to_bq_full_copy",
    default_args=default_args,
    description="Full table copy from Postgres to BigQuery",
    schedule_interval="0 2 * * *",  # 2 AM daily
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["etl", "postgres", "bigquery"],
) as dag:
    for table in TABLES:
        PythonOperator(
            task_id=f"copy_{table}",
            python_callable=copy_table,
            op_kwargs={"table_name": table},
        )
