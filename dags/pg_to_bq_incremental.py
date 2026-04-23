"""
Incremental sync from Postgres to BigQuery with hard-delete detection.
Uses updated_at column for change detection and reconciliation for deletes.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

from lib.loaders.bigquery import BigQueryLoader
from lib.connectors.postgres import PostgresConnector
from lib.transforms.hard_delete_checker import HardDeleteChecker

default_args = {
    "owner": "data-eng",
    "depends_on_past": True,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
}

INCREMENTAL_TABLES = [
    "transactions", "card_transactions", "ach_transfers",
    "wire_transfers", "deposits", "withdrawals",
    "kyc_verifications", "aml_alerts", "audit_events",
    "ledger_entries", "daily_balances",
]

def incremental_copy(table_name: str, **kwargs):
    pg = PostgresConnector(schema="app")
    bq = BigQueryLoader(dataset="acme_raw")
    
    last_sync = kwargs["ti"].xcom_pull(key=f"last_sync_{table_name}")
    
    df = pg.read_incremental(table_name, since=last_sync)
    if len(df) > 0:
        bq.merge_table(table_name, df, merge_key="id")
    
    kwargs["ti"].xcom_push(key=f"last_sync_{table_name}", value=datetime.utcnow().isoformat())
    return f"Synced {len(df)} rows for {table_name}"

def check_hard_deletes(table_name: str, **kwargs):
    checker = HardDeleteChecker(source_schema="app", target_dataset="acme_raw")
    deleted_count = checker.reconcile(table_name)
    return f"Found {deleted_count} hard-deleted rows in {table_name}"

with DAG(
    "pg_to_bq_incremental",
    default_args=default_args,
    description="Incremental Postgres to BigQuery with delete detection",
    schedule_interval="*/15 * * * *",  # every 15 minutes
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["etl", "postgres", "bigquery", "incremental"],
) as dag:
    for table in INCREMENTAL_TABLES:
        sync = PythonOperator(
            task_id=f"sync_{table}",
            python_callable=incremental_copy,
            op_kwargs={"table_name": table},
        )
        delete_check = PythonOperator(
            task_id=f"delete_check_{table}",
            python_callable=check_hard_deletes,
            op_kwargs={"table_name": table},
        )
        sync >> delete_check
