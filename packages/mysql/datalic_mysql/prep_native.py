"""Tier 2 native-script surface for MySQL.

Implements the per-driver `PrepNativeMixin` Protocol the harness
expects (see ``datalic-db-core/datalic_db_core/prep_native.py``):

  - ``script_language``           — set to ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— validates via the shared sqlglot
                                    walker, runs inside an implicit
                                    transaction the mixin always rolls
                                    back; captures rows-affected from
                                    ``cursor.rowcount``
  - ``apply_native_script(...)``  — re-validates from scratch (the
                                    preview's pass is not load-bearing
                                    here), runs for real and commits
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX
                                    today)

The agent writes idiomatic MySQL — backtick identifiers, ``REPLACE
INTO``, ``ON DUPLICATE KEY UPDATE``, etc. — and the walker passes it
verbatim. We don't parse-and-rewrite.

Rows-affected: aiomysql exposes ``cursor.rowcount`` after execute; for
DDL it's ``-1`` or ``0`` depending on the operation, which we surface
as ``None`` rather than a misleading zero.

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


def _normalize_rowcount(rc: Any) -> Optional[int]:
    """aiomysql returns -1 for DDL or operations with no row count;
    treat that as 'unknown' rather than a misleading zero."""
    if rc is None:
        return None
    try:
        ival = int(rc)
    except (TypeError, ValueError):
        return None
    if ival < 0:
        return None
    return ival


class MysqlPrepNativeMixin:
    """MySQL implementation of the PrepNativeMixin Protocol.

    Mixed into ``MySQLConnector`` alongside the read/write/prep mixins.
    Expects ``self._pool`` (an aiomysql.Pool) on the connector.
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
        """Dry-run a script. Validates allowlist, runs against the
        connection, ALWAYS rolls back. Returns rows-affected estimate
        and a small sample of returned rows (for SELECT).

        Raises:
            NativeScriptError on any allowlist violation.
        """
        validated = validate_sql_script(script, dialect="mysql")

        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        rows_affected: Optional[int] = None
        sample_rows: List[Dict[str, Any]] = []
        notes: List[str] = []

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            await conn.begin()
            try:
                # DictCursor so SELECT samples come back row-as-dict
                import aiomysql  # local import to avoid type bleed
                async with conn.cursor(aiomysql.DictCursor) as cur:
                    await cur.execute(script)
                    if validated.statement_type == "SELECT":
                        fetched = await cur.fetchall()
                        sample_rows = [dict(r) for r in fetched[:_SAMPLE_ROW_LIMIT]]
                        if len(fetched) > _SAMPLE_ROW_LIMIT:
                            notes.append(
                                f"sample truncated to {_SAMPLE_ROW_LIMIT} of "
                                f"{len(fetched)} rows"
                            )
                    else:
                        rows_affected = _normalize_rowcount(cur.rowcount)
            finally:
                # Always roll back the preview, regardless of outcome.
                await conn.rollback()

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
        preview's allowlist pass is NOT load-bearing here. Defense in
        depth.
        """
        validated = validate_sql_script(script, dialect="mysql")

        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            import aiomysql
            async with conn.cursor(aiomysql.DictCursor) as cur:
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
        """Install a schema-level validator. Tighter allowlist than
        ``apply_native_script`` — CREATE [UNIQUE] INDEX only today.
        """
        validated = validate_schema_validator_script(script, dialect="mysql")

        if getattr(self, "_pool", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        async with self._pool.acquire() as conn:  # type: ignore[attr-defined]
            async with conn.cursor() as cur:
                await cur.execute(script)
            await conn.commit()

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "language": "sql",
        }


__all__ = [
    "MysqlPrepNativeMixin",
    "_normalize_rowcount",
]
