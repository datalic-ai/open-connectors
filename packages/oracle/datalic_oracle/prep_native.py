"""Tier 2 native-script surface for Oracle Database.

Implements the per-driver `PrepNativeMixin` Protocol the harness
expects:

  - ``script_language``           — ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— sqlglot-validates (oracle dialect),
                                    runs in an implicit transaction
                                    we ALWAYS roll back; captures
                                    rows-affected from cursor.rowcount
  - ``apply_native_script(...)``  — re-validates from scratch,
                                    runs for real and commits
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX
                                    today)

Oracle defaults to autocommit-off, so DML opens an implicit transaction
that ``await conn.rollback()`` cleans up. ``cursor.rowcount`` is ``-1``
when not applicable (DDL or pre-execute); ``_normalize_rowcount``
surfaces that as ``None`` rather than a misleading 0.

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


def _normalize_rowcount(rc: Any) -> Optional[int]:
    """oracledb cursor.rowcount returns -1 when not applicable
    (DDL or pre-execute). Surface as None rather than 0."""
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
    """Oracle async cursors return rows as tuples + a separate
    description for column names. Zip into a dict."""
    cols = [d[0] for d in description] if description else []
    return dict(zip(cols, row))


class OraclePrepNativeMixin:
    """Oracle implementation of the PrepNativeMixin Protocol.

    Mixed into ``OracleConnector``. Expects ``self._pool`` (an
    ``oracledb.AsyncConnectionPool``).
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
        validated = validate_sql_script(script, dialect="oracle")

        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        rows_affected: Optional[int] = None
        sample_rows: List[Dict[str, Any]] = []
        notes: List[str] = []

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            cur = conn.cursor()
            try:
                try:
                    await cur.execute(script)
                    if validated.statement_type == "SELECT":
                        fetched = await cur.fetchall()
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
                    # Always roll back the implicit transaction.
                    await conn.rollback()
            finally:
                cur.close()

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
        validated = validate_sql_script(script, dialect="oracle")

        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            cur = conn.cursor()
            try:
                await cur.execute(script)
                if validated.statement_type == "SELECT":
                    fetched = await cur.fetchall()
                    return {
                        "success": True,
                        "statement_type": "SELECT",
                        "target_tables": validated.target_tables,
                        "rows_affected": 0,
                        "rows_returned": len(fetched),
                        "language": "sql",
                    }
                rows_affected = _normalize_rowcount(cur.rowcount) or 0
            finally:
                cur.close()
            await conn.commit()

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
        validated = validate_schema_validator_script(script, dialect="oracle")

        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            cur = conn.cursor()
            try:
                await cur.execute(script)
            finally:
                cur.close()
            await conn.commit()

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "language": "sql",
        }


__all__ = [
    "OraclePrepNativeMixin",
    "_normalize_rowcount",
]
