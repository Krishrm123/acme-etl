
"""
Incremental sync from Postgres to BigQuery with hard-delete detection.
Uses updated_at column for change detection and reconciliation for deletes.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from lib.loaders.bigquery import BigQueryLoader
from lib.connectors.postgres import PostgresConnector
from lib.transforms.hard_delete_checker import HardDeleteChecker
from lib.watermark import WatermarkStore  # NEW — persistent watermark

default_args = {
    "owner": "data-eng",
    "depends_on_past": False,           
    "email_on_failure": True,           
    "email": ["data-alerts@acme-financial.com"],
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(hours=1),  # FIX: prevents zombie tasks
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

    # FIX: Read watermark from persistent store instead of XCom
    watermark = WatermarkStore(pg)
    last_sync = watermark.get(table_name)  # Returns None on first run

    df = pg.read_incremental(table_name, since=last_sync)

    if len(df) == 0:
        return f"No new rows for {table_name} since {last_sync}"

    bq.merge_table(table_name, df, merge_key="id")

    # FIX: Persist watermark AFTER successful BQ write
    # If BQ write fails, watermark is NOT updated — safe retry on next run
    new_watermark = df["updated_at"].max().isoformat()
    watermark.set(table_name, new_watermark)

    return f"Synced {len(df)} rows for {table_name} (watermark: {new_watermark})"


def check_hard_deletes(table_name: str, **kwargs):
    """Detect rows deleted from Postgres that still exist in BigQuery."""
    checker = HardDeleteChecker(
        source_schema="app",
        target_dataset="acme_raw"
    )
    deleted_count = checker.reconcile(table_name)
    return f"Found {deleted_count} hard-deleted rows in {table_name}"


# FIX: max_active_tasks=3 prevents all 11 tables syncing simultaneously
# Original had no limit — 11 parallel Postgres connections on every run
with DAG(
    "pg_to_bq_incremental",
    default_args=default_args,
    description="Incremental Postgres → BigQuery with persistent watermark",
    schedule_interval="*/15 * * * *",  # every 15 minutes
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_tasks=3,   # FIX: was missing — now max 3 tables sync at once
    tags=["etl", "postgres", "bigquery", "incremental"],
) as dag:

    for table in INCREMENTAL_TABLES:
        with TaskGroup(group_id=f"sync_{table}") as tg:

            sync = PythonOperator(
                task_id="copy",
                python_callable=incremental_copy,
                op_kwargs={"table_name": table},
            )

            delete_check = PythonOperator(
                task_id="delete_check",
                python_callable=check_hard_deletes,
                op_kwargs={"table_name": table},
            )

            sync >> delete_check
