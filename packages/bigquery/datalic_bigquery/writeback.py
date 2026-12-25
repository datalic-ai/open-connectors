"""BigQuery write-back for datalic-dataprep.

Uses google-cloud-bigquery's insert_rows_json for streaming insert
(up to 1MB per batch). For very large writes, users should use
load_table_from_uri with GCS staging — out of scope for in-pipeline writes.

Modes:
  new      — DDL CREATE TABLE + insert_rows_json
  replace  — ALTER TABLE RENAME existing -> <bak>, CREATE + insert
  in_place — CREATE TABLE <bak> AS SELECT snapshot, TRUNCATE + insert
"""

from __future__ import annotations

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from datalic_db_core.writeback import (
    BackupRef,
    WriteNotSupportedError,
    WriteResult,
    WriteTargetSpec,
)


_wb_executor = ThreadPoolExecutor(max_workers=4)


def _run_sync(fn, *args, **kwargs):
    loop = asyncio.get_event_loop()
    return loop.run_in_executor(_wb_executor, lambda: fn(*args, **kwargs))


def _q(ident: str) -> str:
    """BigQuery uses backtick identifier quoting."""
    return "`" + ident.replace("`", "``") + "`"


def _fq(target: WriteTargetSpec) -> str:
    """BQ fully qualified: `dataset.table` (project inferred from client)."""
    if target.schema and target.table:
        return f"{_q(target.schema)}.{_q(target.table)}"
    return _q(target.table or "")


def _duckdb_to_bq_type(t: str) -> str:
    t = t.lower()
    return {
        "string": "STRING",
        "integer": "INT64",
        "float": "FLOAT64",
        "boolean": "BOOL",
        "date": "DATE",
        "timestamp": "TIMESTAMP",
        "time": "TIME",
        "json": "JSON",
        "binary": "BYTES",
    }.get(t, "STRING")


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets
    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


class BigQueryWriteMixin:
    """Mixed into BigQueryConnector. Expects sync `self._client` bigquery.Client."""

    database_type = "bigquery"
    BATCH_SIZE = 500  # BQ streaming insert batch sweet spot

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    def _exists_sync(self, dataset: str, table: str) -> bool:
        from google.api_core.exceptions import NotFound  # type: ignore
        try:
            self._client.get_table(f"{dataset}.{table}")  # type: ignore[attr-defined]
            return True
        except NotFound:
            return False

    def _query_sync(self, sql: str):
        job = self._client.query(sql)  # type: ignore[attr-defined]
        job.result()  # wait for completion
        return job

    def _insert_rows_sync(self, dataset: str, table: str, rows: list[dict]):
        if not rows:
            return
        table_ref = f"{dataset}.{table}"
        for start in range(0, len(rows), self.BATCH_SIZE):
            batch = rows[start:start + self.BATCH_SIZE]
            errors = self._client.insert_rows_json(table_ref, batch)  # type: ignore[attr-defined]
            if errors:
                raise RuntimeError(f"BigQuery insert errors: {errors}")

    async def write_new(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        fq = _fq(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_new requires target.columns")
        if not target.schema:
            raise ValueError("BigQuery writes require target.schema (dataset)")
        row_dicts = [{c: row.get(c) for c in col_names} for row in rows]

        def work():
            if self._exists_sync(target.schema, target.table or ""):
                raise ValueError(
                    f"Target already exists: {fq}. Use mode='replace' to overwrite."
                )
            col_defs = ", ".join(
                f"{_q(c)} {_duckdb_to_bq_type(t)}" for c, t in target.columns
            )
            self._query_sync(f"CREATE TABLE {fq} ({col_defs})")
            self._insert_rows_sync(target.schema, target.table or "", row_dicts)

        await _run_sync(work)

        return WriteResult(
            run_id=run_id, mode="new", rows_written=len(row_dicts),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=fq,
        )

    async def write_replace(self, target, rows, *, backup=True, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        fq = _fq(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_replace requires target.columns")
        if not target.schema:
            raise ValueError("BigQuery writes require target.schema (dataset)")
        row_dicts = [{c: row.get(c) for c in col_names} for row in rows]
        bak_ref_holder = {"ref": None}

        def work():
            exists = self._exists_sync(target.schema, target.table or "")
            if exists and backup:
                bak_name = f"{target.table}_bak_{_ts_suffix()}"
                self._query_sync(f"ALTER TABLE {fq} RENAME TO {_q(bak_name)}")
                bak_ref_holder["ref"] = BackupRef(
                    backend="bigquery",
                    identifier=f"{_q(target.schema)}.{_q(bak_name)}",
                    original=fq, created_at=datetime.now(timezone.utc),
                    extra={"run_id": run_id},
                )
            elif exists:
                self._query_sync(f"DROP TABLE {fq}")
            col_defs = ", ".join(
                f"{_q(c)} {_duckdb_to_bq_type(t)}" for c, t in target.columns
            )
            self._query_sync(f"CREATE TABLE {fq} ({col_defs})")
            self._insert_rows_sync(target.schema, target.table or "", row_dicts)

        await _run_sync(work)

        return WriteResult(
            run_id=run_id, mode="replace", rows_written=len(row_dicts),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=fq, backup=bak_ref_holder["ref"],
        )

    async def write_in_place(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        fq = _fq(target)
        col_names = [c for c, _t in target.columns] if target.columns else []
        if not col_names:
            raise ValueError("write_in_place requires target.columns")
        if not target.schema:
            raise ValueError("BigQuery writes require target.schema (dataset)")
        row_dicts = [{c: row.get(c) for c in col_names} for row in rows]
        bak_ref_holder = {"ref": None}

        def work():
            if not self._exists_sync(target.schema, target.table or ""):
                raise ValueError(
                    f"In-place mode requires existing target: {fq}"
                )
            bak_name = f"{target.table}_bak_{_ts_suffix()}"
            bak_fq = f"{_q(target.schema)}.{_q(bak_name)}"
            self._query_sync(
                f"CREATE TABLE {bak_fq} AS SELECT * FROM {fq}"
            )
            bak_ref_holder["ref"] = BackupRef(
                backend="bigquery", identifier=bak_fq,
                original=fq, created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id, "mode": "snapshot"},
            )
            self._query_sync(f"TRUNCATE TABLE {fq}")
            self._insert_rows_sync(target.schema, target.table or "", row_dicts)

        await _run_sync(work)

        return WriteResult(
            run_id=run_id, mode="in_place", rows_written=len(row_dicts),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=fq, backup=bak_ref_holder["ref"],
        )


__all__ = ["BackupRef", "BigQueryWriteMixin", "WriteNotSupportedError",
           "WriteResult", "WriteTargetSpec"]
