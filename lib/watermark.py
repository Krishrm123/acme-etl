"""
lib/watermark.py
================
Persistent watermark store for incremental ETL pipelines.

Replaces XCom-based watermark tracking which was lost on DAG failure,
causing full table re-syncs and duplicate rows in BigQuery.

Usage:
    watermark = WatermarkStore(pg_connector)
    last_sync = watermark.get("transactions")   # None on first run
    watermark.set("transactions", "2026-06-14T10:30:00")

The watermark table is created automatically on first use.

"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Optional

logger = logging.getLogger(__name__)

CREATE_TABLE_SQL = """
    create table if not exists etl_watermarks (
        table_name   varchar(255) primary key,
        last_sync_at timestamp with time zone,
        updated_at   timestamp with time zone default now(),
        run_count    integer default 0
    );
"""

GET_WATERMARK_SQL = """
    select last_sync_at
    from etl_watermarks
    where table_name = %s;
"""

UPSERT_WATERMARK_SQL = """
    insert into etl_watermarks (table_name, last_sync_at, updated_at, run_count)
    values (%s, %s, now(), 1)
    on conflict (table_name)
    do update set
        last_sync_at = excluded.last_sync_at,
        updated_at   = now(),
        run_count    = etl_watermarks.run_count + 1;
"""


class WatermarkStore:
    """
    Persistent watermark store backed by a Postgres table.

    Survives DAG failures unlike XCom  each table tracks its own
    high-water mark independently so a failure in one table doesn't
    affect others.
    """

    def __init__(self, pg_connector) -> None:
        self.pg = pg_connector
        self._ensure_table()

    def _ensure_table(self) -> None:
        """Create watermark table if it doesn't exist."""
        try:
            self.pg.execute(CREATE_TABLE_SQL)
            logger.debug("Watermark table ready")
        except Exception as e:
            logger.error("Failed to create watermark table: %s", e)
            raise

    def get(self, table_name: str) -> Optional[str]:
        """
        Get the last successful sync timestamp for a table.
        Returns None if this is the first run for this table.
        """
        try:
            result = self.pg.fetch_one(GET_WATERMARK_SQL, (table_name,))
            if result and result[0]:
                ts = result[0].isoformat()
                logger.info("Watermark for %s: %s", table_name, ts)
                return ts
            logger.info("No watermark found for %s — full sync will run", table_name)
            return None
        except Exception as e:
            logger.error("Failed to get watermark for %s: %s", table_name, e)
            raise

    def set(self, table_name: str, timestamp: str) -> None:
        """
        Persist the high-water mark for a table after a successful sync.
        Only call this AFTER the target write succeeds — never before.
        """
        try:
            self.pg.execute(UPSERT_WATERMARK_SQL, (table_name, timestamp))
            logger.info("Watermark updated for %s → %s", table_name, timestamp)
        except Exception as e:
            logger.error("Failed to set watermark for %s: %s", table_name, e)
            raise

    def reset(self, table_name: str) -> None:
        """
        Reset watermark to force a full re-sync on next run.
        Use carefully — triggers full table reload from Postgres.
        """
        try:
            self.pg.execute(
                "delete from etl_watermarks where table_name = %s",
                (table_name,)
            )
            logger.warning("Watermark RESET for %s — next run will full-sync", table_name)
        except Exception as e:
            logger.error("Failed to reset watermark for %s: %s", table_name, e)
            raise

    def status(self) -> list[dict]:
        """Return watermark status for all tables — useful for monitoring."""
        try:
            rows = self.pg.fetch_all(
                "select table_name, last_sync_at, updated_at, run_count "
                "from etl_watermarks order by table_name"
            )
            return [
                {
                    "table": r[0],
                    "last_sync_at": r[1].isoformat() if r[1] else None,
                    "updated_at": r[2].isoformat() if r[2] else None,
                    "run_count": r[3],
                }
                for r in (rows or [])
            ]
        except Exception as e:
            logger.error("Failed to fetch watermark status: %s", e)
            raise
