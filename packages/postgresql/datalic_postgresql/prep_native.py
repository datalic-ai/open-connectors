"""Tier 2 native-script surface for Postgres.

Implements the per-driver `PrepNativeMixin` Protocol the harness
expects (see ``datalic-db-core/datalic_db_core/prep_native.py``):

  - ``script_language``           — set to ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— validates via the shared sqlglot
                                    walker, runs inside a
                                    ``BEGIN…ROLLBACK`` transaction so
                                    no changes persist; captures
                                    rows-affected from asyncpg's
                                    execute-status string
  - ``apply_native_script(...)``  — re-validates from scratch (the
                                    preview's pass is not load-bearing
                                    here), runs for real
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX
                                    today)

The agent writes idiomatic Postgres SQL — RETURNING, CTEs,
``WHERE 1=1`` escape valve, etc. — and the walker passes it
verbatim. We don't parse-and-rewrite.

Rows-affected parsing: asyncpg's ``Connection.execute`` returns the
PostgreSQL command tag string — ``"UPDATE 5"`` / ``"DELETE 3"`` /
``"INSERT 0 1"``. Last whitespace-separated token is the row count
for UPDATE/DELETE; for INSERT the format is ``"INSERT oid count"``
where the count is also the last token. ``_parse_command_tag_rowcount``
handles both shapes.

Refs:
    Companion: datalic-ai/datalic-db-core (sqlglot walker)
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from datalic_db_core.prep_native import (
    validate_schema_validator_script,
    validate_sql_script,
)

logger = logging.getLogger(__name__)


_SAMPLE_ROW_LIMIT = 10  # how many rows of a SELECT to surface in preview


class PostgresPrepNativeMixin:
    """Postgres implementation of the PrepNativeMixin Protocol.

    Mixed into ``PostgreSQLConnector`` alongside ``BaseSQLColumnStatsMixin``,
    ``PostgresPrepMixin`` (legacy DSL prep), and the read/write mixins.
    Expects ``self._pool`` (an asyncpg.Pool) on the connector — populated
    by ``connect()``.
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
        """Dry-run a script. Validates allowlist, runs in a
        transaction we roll back, captures rows-affected and a small
        sample of returned rows (for SELECT).

        Raises:
            NativeScriptError on any allowlist violation.
        """
        validated = validate_sql_script(script, dialect="postgres")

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
                # Always roll back the preview, regardless of whether
                # the script raised. Caller can surface the exception.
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

    # ------------------------------------------------------------------
    # apply_native_script
    # ------------------------------------------------------------------

    async def apply_native_script(
        self,
        *,
        script: str,
        language: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Run a script for real. Re-validates from scratch — the
        preview's allowlist pass is NOT load-bearing here (the script
        body could differ between preview and apply). Defense in
        depth.
        """
        validated = validate_sql_script(script, dialect="postgres")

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
        ``apply_native_script`` — CREATE [UNIQUE] INDEX only today.
        """
        validated = validate_schema_validator_script(script, dialect="postgres")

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


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------


def _parse_command_tag_rowcount(status: str) -> Optional[int]:
    """Parse asyncpg's PostgreSQL command-tag string for row count.

    Examples:
      "UPDATE 5"     → 5
      "DELETE 3"     → 3
      "INSERT 0 7"   → 7   (PG format: "INSERT oid count"; oid is
                            zero in modern PG, count is the row count)
      "SELECT 12"    → 12  (some PG versions tag SELECTs)
      "DO"           → None (DO blocks have no count)
      ""             → None

    Returns ``None`` when the command tag has no numeric tail.
    """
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
    "PostgresPrepNativeMixin",
    "_parse_command_tag_rowcount",
]
