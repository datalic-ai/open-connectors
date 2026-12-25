"""Tier 2 native-script surface for ClickHouse.

ClickHouse is COW-immutable and doesn't support traditional
transactions. ``ALTER TABLE ... UPDATE / DELETE`` are async mutations
(queued, eventually-consistent), not synchronous DML. The implication
for preview:

  - SELECT preview is straightforward — run + sample.
  - DML preview cannot honestly dry-run without queueing the mutation.
    This mixin runs ``EXPLAIN SYNTAX`` (and falls back to a
    parser-only check if EXPLAIN errors) and surfaces a note that
    the connector cannot transactionally roll back. The actual change
    happens on ``apply_native_script`` — the host's snapshot+undo
    layer provides the safety net.

  - ``script_language``           — ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— SELECT runs directly; DML runs
                                    ``EXPLAIN SYNTAX`` + note
  - ``apply_native_script(...)``  — re-validates from scratch, runs
                                    for real (DML is async; INSERT/
                                    SELECT are synchronous)
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX
                                    today; ClickHouse uses
                                    ``ALTER TABLE ... ADD INDEX`` for
                                    skipping indexes — that's
                                    out-of-scope for the universal
                                    allowlist)

clickhouse-driver is synchronous; every native call goes through
``asyncio.to_thread``. The driver doesn't expose a per-statement
``cursor.rowcount``; for INSERT, the response is a tuple shape
(``(inserted_rows, total_rows_in_batch)``) that we surface as the
row count.

Refs:
    Companion: datalic-ai/datalic-postgresql#5 (parallel wiring)
              datalic-ai/datalic-db-core#42 (driver fan-out tracking)
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from datalic_db_core.prep_native import (
    validate_schema_validator_script,
    validate_sql_script,
)

logger = logging.getLogger(__name__)


_SAMPLE_ROW_LIMIT = 10


def _row_to_dict(row: Any, columns: Optional[List[str]]) -> Dict[str, Any]:
    """clickhouse-driver returns rows as tuples. We zip with column
    names from ``execute_with_column_types`` when available."""
    cols = columns or []
    return dict(zip(cols, row))


class ClickHousePrepNativeMixin:
    """ClickHouse implementation of the PrepNativeMixin Protocol.

    Mixed into ``ClickHouseConnector``. Expects ``self._client`` (a
    sync ``clickhouse_driver.Client``).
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
        validated = validate_sql_script(script, dialect="clickhouse")

        if getattr(self, "_client", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work_select() -> Dict[str, Any]:
            sample_rows: List[Dict[str, Any]] = []
            notes: List[str] = []
            # execute_with_column_types returns (rows, column_metadata)
            try:
                rows, col_meta = self._client.execute_with_column_types(  # type: ignore[attr-defined]
                    script
                )
                column_names = [c[0] for c in col_meta] if col_meta else []
            except AttributeError:
                rows = self._client.execute(script)  # type: ignore[attr-defined]
                column_names = []
            sample_rows = [
                _row_to_dict(r, column_names)
                for r in rows[:_SAMPLE_ROW_LIMIT]
            ]
            if len(rows) > _SAMPLE_ROW_LIMIT:
                notes.append(
                    f"sample truncated to {_SAMPLE_ROW_LIMIT} of "
                    f"{len(rows)} rows"
                )
            return {"sample_rows": sample_rows, "notes": notes}

        def _work_explain() -> Dict[str, Any]:
            """For DML, run EXPLAIN SYNTAX to validate the parser
            without queuing a mutation. ClickHouse's ALTER UPDATE/
            DELETE are async — there's no synchronous rollback."""
            notes: List[str] = [
                "ClickHouse does not support transactional rollback "
                "for DML. Preview ran EXPLAIN SYNTAX only — the actual "
                "change happens on apply_native_script. The host's "
                "snapshot+undo layer provides the safety net."
            ]
            try:
                rows = self._client.execute(f"EXPLAIN SYNTAX {script}")  # type: ignore[attr-defined]
                if rows:
                    explained = "\n".join(str(r[0]) for r in rows[:20])
                    notes.append(f"EXPLAIN SYNTAX:\n{explained}")
            except Exception as e:  # noqa: BLE001
                # EXPLAIN may not be available for all statement
                # shapes; surface the failure as a note so the user
                # sees the connector tried.
                logger.warning(
                    "[ClickHousePrepNative] EXPLAIN SYNTAX failed: %s", e
                )
                notes.append(
                    f"EXPLAIN SYNTAX failed ({type(e).__name__}); "
                    f"the script parsed but the planner couldn't "
                    f"explain it."
                )
            return {"notes": notes}

        if validated.statement_type == "SELECT":
            result = await self._run(_work_select)
            sample_rows = result["sample_rows"]
            notes = result["notes"]
        else:
            result = await self._run(_work_explain)
            sample_rows = []
            notes = result["notes"]

        return {
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "has_where_clause": validated.has_where_clause,
            "rows_affected_estimate": None,  # ClickHouse doesn't
                                             # report a reliable count
                                             # without executing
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
        validated = validate_sql_script(script, dialect="clickhouse")

        if getattr(self, "_client", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work_select() -> int:
            rows = self._client.execute(script)  # type: ignore[attr-defined]
            return len(rows)

        def _work_dml() -> int:
            # clickhouse-driver returns various shapes per statement
            # type; we don't try to pretend we know the affected row
            # count for ALTER UPDATE/DELETE (they're async). For
            # INSERT, the driver returns a (inserted, total) tuple
            # in some versions; otherwise the count is unknowable
            # synchronously.
            result = self._client.execute(script)  # type: ignore[attr-defined]
            if isinstance(result, tuple) and len(result) >= 1:
                try:
                    return int(result[0])
                except (TypeError, ValueError):
                    return 0
            return 0

        if validated.statement_type == "SELECT":
            rows_returned = await self._run(_work_select)
            return {
                "success": True,
                "statement_type": "SELECT",
                "target_tables": validated.target_tables,
                "rows_affected": 0,
                "rows_returned": rows_returned,
                "language": "sql",
            }

        rows_affected = await self._run(_work_dml)

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "rows_affected": rows_affected,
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
        validated = validate_schema_validator_script(script, dialect="clickhouse")

        if getattr(self, "_client", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        await self._run(self._client.execute, script)  # type: ignore[attr-defined]

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "language": "sql",
        }


__all__ = [
    "ClickHousePrepNativeMixin",
]
