"""DuckDB ingestion helpers — native readers (`read_csv_auto`, `read_parquet`).

These are lightweight wrappers around DuckDB's own file readers so
callers don't hand-build the DDL. Each helper is idempotent (CREATE OR
REPLACE TABLE) — re-running on the same table swaps the data.

Callers pass a live `duckdb.DuckDBPyConnection`. The helpers do not open
or own the connection; lifecycle is the caller's concern.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def ensure_schema(db: Any, schema: str) -> None:
    """Create `schema` if it doesn't exist. No-op if already present."""
    db.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')


def drop_table(db: Any, schema: str, table: str) -> None:
    """Drop `schema.table` — silently succeeds if missing."""
    db.execute(f'DROP TABLE IF EXISTS "{schema}"."{table}"')


def describe_table(db: Any, schema: str, table: str) -> dict:
    """Return `{row_count, columns: [{name, type}]}` for an existing table."""
    col_rows = db.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? "
        "ORDER BY ordinal_position",
        [schema, table],
    ).fetchall()
    row_count = db.execute(
        f'SELECT COUNT(*) FROM "{schema}"."{table}"'
    ).fetchone()[0]
    return {
        "row_count": int(row_count),
        "columns": [{"name": c[0], "type": c[1]} for c in col_rows],
    }


def ingest_csv(
    db: Any, schema: str, table: str, path: str, delim: str = ",",
) -> None:
    """`CREATE OR REPLACE TABLE schema.table` from a CSV file.

    Uses DuckDB's `read_csv_auto` — no pandas materialization, so 200 MB
    files ingest in seconds.
    """
    db.execute(
        f'CREATE OR REPLACE TABLE "{schema}"."{table}" AS '
        f"SELECT * FROM read_csv_auto(?, delim=?)",
        [path, delim],
    )


def ingest_parquet(db: Any, schema: str, table: str, path: str) -> None:
    """`CREATE OR REPLACE TABLE schema.table` from a Parquet file."""
    db.execute(
        f'CREATE OR REPLACE TABLE "{schema}"."{table}" AS '
        f"SELECT * FROM read_parquet(?)",
        [path],
    )
