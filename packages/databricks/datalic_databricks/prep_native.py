"""Tier 2 native-script surface for Databricks SQL.

Databricks SQL warehouses don't support traditional transactions —
Delta Lake provides per-statement atomicity but no client-side
``BEGIN/ROLLBACK`` envelope. The implication for preview:

  - SELECT preview is straightforward — run the read, return rows.
  - DML preview cannot honestly dry-run without changing the table.
    Rather than fake a transaction the dialect doesn't support, this
    mixin uses ``EXPLAIN`` to surface the planner's row-count
    estimate without executing the DML. The actual change happens
    on ``apply_native_script``, where the host's snapshot+undo
    layer provides the safety net (Delta time-travel can also be
    used for finer-grained recovery).

  - ``script_language``           — ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— SELECT runs directly; DML runs
                                    ``EXPLAIN`` and returns a note
                                    that the connector cannot
                                    transactionally roll back
  - ``apply_native_script(...)``  — re-validates from scratch, runs
                                    for real (per-statement atomic
                                    on Delta tables)
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX)

databricks-sql-connector is synchronous; every native call goes
through ``asyncio.to_thread``.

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
    if rc is None:
        return None
    try:
        ival = int(rc)
    except (TypeError, ValueError):
        return None
    if ival < 0:
        return None
    return ival


def _row_to_dict(row: Any, description: Any) -> Dict[str, Any]:
    cols = [d[0] for d in description] if description else []
    return dict(zip(cols, row))


class DatabricksPrepNativeMixin:
    """Databricks implementation of the PrepNativeMixin Protocol.

    Mixed into ``DatabricksConnector``. Expects ``self._conn`` (a sync
    ``databricks.sql.client.Connection``).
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
        validated = validate_sql_script(script, dialect="databricks")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work_select() -> Dict[str, Any]:
            sample_rows: List[Dict[str, Any]] = []
            notes: List[str] = []
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute(script)
                fetched = cur.fetchall()
                description = cur.description
                sample_rows = [
                    _row_to_dict(r, description)
                    for r in fetched[:_SAMPLE_ROW_LIMIT]
                ]
                if len(fetched) > _SAMPLE_ROW_LIMIT:
                    notes.append(
                        f"sample truncated to {_SAMPLE_ROW_LIMIT} of "
                        f"{len(fetched)} rows"
                    )
            finally:
                cur.close()
            return {"sample_rows": sample_rows, "notes": notes}

        def _work_explain() -> Dict[str, Any]:
            """For DML, run EXPLAIN to surface the planner's plan
            without executing. Databricks' EXPLAIN output is text;
            we surface it verbatim as a note since the planner output
            isn't structured row-count data we can rely on."""
            notes: List[str] = [
                "Databricks SQL does not support transactional "
                "rollback for DML; preview ran EXPLAIN only. The "
                "actual change happens on apply_native_script — "
                "the host's snapshot+undo layer provides the "
                "safety net."
            ]
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute(f"EXPLAIN {script}")
                explained = cur.fetchall()
                if explained:
                    plan_text = "\n".join(str(r[0]) for r in explained[:20])
                    notes.append(f"EXPLAIN plan:\n{plan_text}")
            finally:
                cur.close()
            return {"notes": notes}

        if validated.statement_type == "SELECT":
            result = await asyncio.to_thread(_work_select)
            sample_rows = result["sample_rows"]
            notes = result["notes"]
            rows_affected: Optional[int] = None
        else:
            result = await asyncio.to_thread(_work_explain)
            sample_rows = []
            notes = result["notes"]
            rows_affected = None  # EXPLAIN doesn't give a reliable count

        return {
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "has_where_clause": validated.has_where_clause,
            "rows_affected_estimate": rows_affected,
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
        validated = validate_sql_script(script, dialect="databricks")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work() -> Dict[str, Any]:
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute(script)
                if validated.statement_type == "SELECT":
                    fetched = cur.fetchall()
                    return {"rows_returned": len(fetched), "rows_affected": 0}
                rows_affected = _normalize_rowcount(cur.rowcount) or 0
                return {"rows_returned": 0, "rows_affected": rows_affected}
            finally:
                cur.close()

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
        validated = validate_schema_validator_script(script, dialect="databricks")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work() -> None:
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute(script)
            finally:
                cur.close()

        await asyncio.to_thread(_work)

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "language": "sql",
        }


__all__ = [
    "DatabricksPrepNativeMixin",
    "_normalize_rowcount",
]
