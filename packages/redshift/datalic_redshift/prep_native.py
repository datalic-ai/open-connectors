"""Tier 2 native-script surface for Amazon Redshift.

Redshift is PostgreSQL wire-compatible and uses asyncpg, so this
mixin is the Postgres twin with ``dialect="redshift"`` for sqlglot.

  - ``script_language``           — ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— sqlglot-validates (redshift
                                    dialect), runs in BEGIN…ROLLBACK,
                                    captures rows-affected from
                                    asyncpg's command-tag string
  - ``apply_native_script(...)``  — re-validates from scratch,
                                    runs for real
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX —
                                    Redshift's index syntax differs
                                    from Postgres but the allowlist
                                    parses CREATE INDEX shapes
                                    universally)

Refs:
    Companion: datalic-ai/datalic-postgresql#5 (parallel wiring)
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


class RedshiftPrepNativeMixin:
    """Redshift implementation of the PrepNativeMixin Protocol.

    Mixed into ``RedshiftConnector``. Expects ``self._pool`` (an
    asyncpg.Pool — Redshift speaks the Postgres wire protocol).
    """

    script_language: str = "sql"
    supports_native_script: bool = True

    async def preview_native_script(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        validated = validate_sql_script(script, dialect="redshift")

        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        rows_affected: Optional[int] = None
        sample_rows: List[Dict[str, Any]] = []
        notes: List[str] = []

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            tr = conn.transaction()
            await tr.start()
            try:
                if validated.statement_type == "SELECT":
                    fetched = await conn.fetch(script)
                    sample_rows = [dict(r) for r in fetched[:_SAMPLE_ROW_LIMIT]]
                    if len(fetched) > _SAMPLE_ROW_LIMIT:
                        notes.append(
                            f"sample truncated to {_SAMPLE_ROW_LIMIT} of "
                            f"{len(fetched)} rows"
                        )
                else:
                    status = await conn.execute(script)
                    rows_affected = _parse_command_tag_rowcount(status)
            finally:
                await tr.rollback()

        return {
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "has_where_clause": validated.has_where_clause,
            "rows_affected_estimate": rows_affected,
            "sample_rows": sample_rows,
            "notes": notes,
            "language": "sql",
        }

    async def apply_native_script(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        validated = validate_sql_script(script, dialect="redshift")

        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            if validated.statement_type == "SELECT":
                fetched = await conn.fetch(script)
                return {
                    "success": True,
                    "statement_type": "SELECT",
                    "target_tables": validated.target_tables,
                    "rows_affected": 0,
                    "rows_returned": len(fetched),
                    "language": "sql",
                }
            status = await conn.execute(script)
            rows_affected = _parse_command_tag_rowcount(status) or 0

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "rows_affected": rows_affected,
            "language": "sql",
        }

    async def install_schema_validators(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        validated = validate_schema_validator_script(script, dialect="redshift")

        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            await conn.execute(script)

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "language": "sql",
        }


def _parse_command_tag_rowcount(status: str) -> Optional[int]:
    """Parse asyncpg's PostgreSQL/Redshift command-tag string for
    row count. Examples: ``"UPDATE 5"`` → 5, ``"INSERT 0 7"`` → 7
    (Redshift returns the same shape — last whitespace-separated
    token is the row count for DML)."""
    if not status:
        return None
    parts = status.strip().split()
    if not parts:
        return None
    try:
        return int(parts[-1])
    except (ValueError, IndexError):
        return None


__all__ = [
    "RedshiftPrepNativeMixin",
    "_parse_command_tag_rowcount",
]
