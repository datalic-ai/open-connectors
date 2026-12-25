"""Tier 2 native-script surface for Snowflake.

Implements the per-driver `PrepNativeMixin` Protocol the harness
expects (see ``datalic-db-core/datalic_db_core/prep_native.py``):

  - ``script_language``           — ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— validates via the shared sqlglot
                                    walker (snowflake dialect), runs
                                    inside BEGIN…ROLLBACK so nothing
                                    persists; captures rows-affected
                                    from ``cursor.rowcount``
  - ``apply_native_script(...)``  — re-validates from scratch, runs
                                    for real and commits
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX
                                    today; Snowflake supports search-
                                    optimized indexes natively, but
                                    classic CREATE INDEX is also valid)

Snowflake's Python driver is synchronous; every native call goes
through ``asyncio.to_thread`` to keep the connector's async surface
honest. ``cursor.rowcount`` exposes affected rows after DML;
``-1`` means "not applicable" and we surface that as ``None``.

Refs:
    Companion: datalic-ai/datalic-db-core (sqlglot walker)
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


_SAMPLE_ROW_LIMIT = 10  # how many rows of a SELECT to surface in preview


def _normalize_rowcount(rc: Any) -> Optional[int]:
    """Snowflake driver returns -1 when rowcount is not applicable
    (DDL, SELECT before fetch, or driver edge cases). Surface as None
    rather than a misleading 0."""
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
    """Snowflake cursors return rows as tuples + a separate
    ``description`` for column names. Zip them into a dict."""
    cols = [d[0] for d in description] if description else []
    return dict(zip(cols, row))


class SnowflakePrepNativeMixin:
    """Snowflake implementation of the PrepNativeMixin Protocol.

    Mixed into ``SnowflakeConnector`` alongside the read/write/prep
    mixins. Expects ``self._conn`` (a sync
    ``snowflake.connector.SnowflakeConnection``).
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
        """Dry-run a script. Validates allowlist, runs inside
        BEGIN…ROLLBACK so nothing persists. Returns rows-affected
        estimate and a small sample of returned rows (for SELECT).

        Raises:
            NativeScriptError on any allowlist violation.
        """
        validated = validate_sql_script(script, dialect="snowflake")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work() -> Dict[str, Any]:
            rows_affected: Optional[int] = None
            sample_rows: List[Dict[str, Any]] = []
            notes: List[str] = []
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute("BEGIN")
                try:
                    cur.execute(script)
                    if validated.statement_type == "SELECT":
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
                    else:
                        rows_affected = _normalize_rowcount(cur.rowcount)
                finally:
                    # Always roll back, regardless of outcome.
                    cur.execute("ROLLBACK")
            finally:
                cur.close()
            return {
                "rows_affected": rows_affected,
                "sample_rows": sample_rows,
                "notes": notes,
            }

        result = await asyncio.to_thread(_work)

        return {
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "has_where_clause": validated.has_where_clause,
            "rows_affected_estimate": result["rows_affected"],
            "sample_rows": result["sample_rows"],
            "notes": result["notes"],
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
        """Run a script for real. Re-validates from scratch (defense
        in depth — preview's pass is not load-bearing)."""
        validated = validate_sql_script(script, dialect="snowflake")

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
                self._conn.commit()  # type: ignore[attr-defined]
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
        """Install a schema-level validator. Tighter allowlist than
        ``apply_native_script``."""
        validated = validate_schema_validator_script(script, dialect="snowflake")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work() -> None:
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute(script)
                self._conn.commit()  # type: ignore[attr-defined]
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
    "SnowflakePrepNativeMixin",
    "_normalize_rowcount",
]
