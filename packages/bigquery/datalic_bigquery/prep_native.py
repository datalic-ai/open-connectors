"""Tier 2 native-script surface for BigQuery.

BigQuery uses a REST jobs model — there's no per-connection
transaction handle the client can roll back. Instead, BigQuery
exposes ``dry_run`` jobs that validate syntax + plan + estimate cost
without executing. That's what we use for the DML preview path:

  - SELECT preview = actually run, return sample (read is harmless).
  - DML preview = dry-run job; surfaces statement-type validation
    and bytes-processed estimate; rows-affected estimate is unset
    (BigQuery doesn't predict row count without running).
  - apply_native_script = run for real, return
    ``query_job.num_dml_affected_rows`` after job completes.

  - ``script_language``           — ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— SELECT runs with sample; DML runs
                                    dry_run + note
  - ``apply_native_script(...)``  — re-validates from scratch, runs
                                    for real, returns rows-affected
                                    from ``num_dml_affected_rows``
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX
                                    today)

google-cloud-bigquery is synchronous; every native call goes through
``asyncio.to_thread``.

Refs:
    Companion: datalic-ai/datalic-postgresql#5 (parallel wiring)
              datalic-ai/datalic-db-core#42 (driver fan-out tracking)
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Dict, List, Optional

from datalic_db_core.prep_native import (
    validate_schema_validator_script,
    validate_sql_script,
)

logger = logging.getLogger(__name__)


_SAMPLE_ROW_LIMIT = 10


def _normalize_rowcount(rc: Any) -> Optional[int]:
    """BigQuery's num_dml_affected_rows is None for non-DML
    operations; surface as None rather than 0."""
    if rc is None:
        return None
    try:
        ival = int(rc)
    except (TypeError, ValueError):
        return None
    if ival < 0:
        return None
    return ival


def _row_to_dict(row: Any) -> Dict[str, Any]:
    """BigQuery RowIterator yields google.cloud.bigquery.Row which
    supports both index and key access. ``dict(row)`` works on the
    Row type; fall back to attribute extraction if not."""
    try:
        return dict(row)
    except (TypeError, ValueError):
        # Defensive — Row should be dict-castable, but if a stub
        # passes a tuple, zip with .keys() / similar.
        keys = getattr(row, "keys", None)
        if callable(keys):
            return {k: row[k] for k in row.keys()}
        return {}


class BigQueryPrepNativeMixin:
    """BigQuery implementation of the PrepNativeMixin Protocol.

    Mixed into ``BigQueryConnector``. Expects ``self._client`` (a
    ``google.cloud.bigquery.Client``).
    """

    # Protocol fields
    script_language: str = "sql"
    supports_native_script: bool = True

    # ------------------------------------------------------------------
    # preview_native_script
    # ------------------------------------------------------------------

    async def preview_native_script(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        validated = validate_sql_script(script, dialect="bigquery")

        if getattr(self, "_client", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work_select() -> Dict[str, Any]:
            sample_rows: List[Dict[str, Any]] = []
            notes: List[str] = []
            query_job = self._client.query(script)  # type: ignore[attr-defined]
            iterator = query_job.result()
            collected: List[Any] = []
            for row in iterator:
                collected.append(row)
                if len(collected) >= _SAMPLE_ROW_LIMIT + 1:
                    break
            sample_rows = [_row_to_dict(r) for r in collected[:_SAMPLE_ROW_LIMIT]]
            if len(collected) > _SAMPLE_ROW_LIMIT:
                notes.append(
                    f"sample truncated to {_SAMPLE_ROW_LIMIT} rows; the "
                    f"full result set may be larger"
                )
            return {"sample_rows": sample_rows, "notes": notes}

        def _work_dml_dry_run() -> Dict[str, Any]:
            """Dry-run job validates syntax + planning without
            executing. BigQuery returns bytes-processed estimate but
            not row count (since the job doesn't execute)."""
            from google.cloud import bigquery as _bq

            job_config = _bq.QueryJobConfig(dry_run=True, use_query_cache=False)
            query_job = self._client.query(script, job_config=job_config)  # type: ignore[attr-defined]

            notes: List[str] = [
                "BigQuery has no transactional rollback for single "
                "DML statements; preview ran a dry-run job (validates "
                "syntax + plans without executing). The actual change "
                "happens on apply_native_script — single DML is atomic "
                "in BigQuery's storage layer."
            ]
            bytes_processed = getattr(query_job, "total_bytes_processed", None)
            if bytes_processed is not None:
                notes.append(
                    f"Estimated bytes processed: {bytes_processed:,}"
                )
            return {"notes": notes}

        if validated.statement_type == "SELECT":
            result = await asyncio.to_thread(_work_select)
            sample_rows = result["sample_rows"]
            notes = result["notes"]
        else:
            result = await asyncio.to_thread(_work_dml_dry_run)
            sample_rows = []
            notes = result["notes"]

        return {
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "has_where_clause": validated.has_where_clause,
            "rows_affected_estimate": None,  # dry_run doesn't predict
                                             # row count
            "sample_rows": sample_rows,
            "notes": notes,
            "language": "sql",
        }

    # ------------------------------------------------------------------
    # apply_native_script
    # ------------------------------------------------------------------

    async def apply_native_script(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        validated = validate_sql_script(script, dialect="bigquery")

        if getattr(self, "_client", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work() -> Dict[str, Any]:
            query_job = self._client.query(script)  # type: ignore[attr-defined]
            iterator = query_job.result()  # blocks until done
            if validated.statement_type == "SELECT":
                rows = list(iterator)
                return {
                    "rows_returned": len(rows),
                    "rows_affected": 0,
                }
            rows_affected = _normalize_rowcount(
                getattr(query_job, "num_dml_affected_rows", None)
            ) or 0
            return {
                "rows_returned": 0,
                "rows_affected": rows_affected,
            }

        result = await asyncio.to_thread(_work)

        if validated.statement_type == "SELECT":
            return {
                "success": True,
                "statement_type": "SELECT",
                "target_tables": validated.target_tables,
                "rows_affected": 0,
                "rows_returned": result["rows_returned"],
                "language": "sql",
            }

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "rows_affected": result["rows_affected"],
            "language": "sql",
        }

    # ------------------------------------------------------------------
    # install_schema_validators
    # ------------------------------------------------------------------

    async def install_schema_validators(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        validated = validate_schema_validator_script(script, dialect="bigquery")

        if getattr(self, "_client", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work() -> None:
            query_job = self._client.query(script)  # type: ignore[attr-defined]
            query_job.result()  # blocks until done

        await asyncio.to_thread(_work)

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "language": "sql",
        }


__all__ = [
    "BigQueryPrepNativeMixin",
    "_normalize_rowcount",
]
