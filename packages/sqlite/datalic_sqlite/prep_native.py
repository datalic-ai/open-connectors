"""Tier 2 native-script surface for SQLite.

Implements the per-driver `PrepNativeMixin` Protocol the harness
expects (see ``datalic-db-core/datalic_db_core/prep_native.py``):

  - ``script_language``           — set to ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— validates via the shared sqlglot
                                    walker (sqlite dialect), runs in a
                                    transaction we ALWAYS roll back;
                                    captures rows-affected from
                                    ``cursor.rowcount``
  - ``apply_native_script(...)``  — re-validates from scratch (defense
                                    in depth), runs for real, commits
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX
                                    today)

The agent writes idiomatic SQLite — INTEGER PRIMARY KEY, ``WITHOUT
ROWID``, ``json_extract``, etc. — and the walker passes it verbatim.
We don't parse-and-rewrite.

aiosqlite mirrors the stdlib ``sqlite3`` API. ``cursor.rowcount`` is
``-1`` when not applicable (DDL, SELECT, or before a row-changing
statement runs); we surface that as ``None``.

SQLite uses a single connection (``self._conn``), not a pool — there
is no parallelism guarantee, but the driver is the same shape as the
others apart from that.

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
    """sqlite3 / aiosqlite return -1 when row count is not applicable
    (DDL, SELECT, or before a DML statement runs); surface as None."""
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
    """aiosqlite.Row supports both index and key access. Try mapping
    via ``keys()`` first; fall back to dict() (works on plain tuples
    only if zip with description is set up — usually not the case)."""
    try:
        return {k: row[k] for k in row.keys()}
    except (AttributeError, TypeError):
        return dict(row)


class SqlitePrepNativeMixin:
    """SQLite implementation of the PrepNativeMixin Protocol.

    Mixed into ``SQLiteConnector`` alongside the read/write/prep
    mixins. Expects ``self._conn`` (an aiosqlite.Connection).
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
        connection inside a savepoint we ALWAYS roll back. Returns
        rows-affected estimate and a small sample of returned rows
        (for SELECT).

        Raises:
            NativeScriptError on any allowlist violation.
        """
        validated = validate_sql_script(script, dialect="sqlite")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        rows_affected: Optional[int] = None
        sample_rows: List[Dict[str, Any]] = []
        notes: List[str] = []

        # Use a SAVEPOINT so we can roll back without disturbing any
        # outer transaction the caller might have opened. SQLite
        # supports nested savepoints.
        await self._conn.execute("SAVEPOINT prep_native_preview")  # type: ignore[attr-defined]
        try:
            cur = await self._conn.execute(script)  # type: ignore[attr-defined]
            try:
                if validated.statement_type == "SELECT":
                    fetched = await cur.fetchall()
                    sample_rows = [_row_to_dict(r) for r in fetched[:_SAMPLE_ROW_LIMIT]]
                    if len(fetched) > _SAMPLE_ROW_LIMIT:
                        notes.append(
                            f"sample truncated to {_SAMPLE_ROW_LIMIT} of "
                            f"{len(fetched)} rows"
                        )
                else:
                    rows_affected = _normalize_rowcount(cur.rowcount)
            finally:
                await cur.close()
        finally:
            # Always roll the savepoint back, regardless of outcome.
            await self._conn.execute(  # type: ignore[attr-defined]
                "ROLLBACK TO SAVEPOINT prep_native_preview"
            )
            await self._conn.execute(  # type: ignore[attr-defined]
                "RELEASE SAVEPOINT prep_native_preview"
            )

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
        validated = validate_sql_script(script, dialect="sqlite")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        cur = await self._conn.execute(script)  # type: ignore[attr-defined]
        try:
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
            await cur.close()

        await self._conn.commit()  # type: ignore[attr-defined]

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
        validated = validate_schema_validator_script(script, dialect="sqlite")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        cur = await self._conn.execute(script)  # type: ignore[attr-defined]
        await cur.close()
        await self._conn.commit()  # type: ignore[attr-defined]

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "language": "sql",
        }


__all__ = [
    "SqlitePrepNativeMixin",
    "_normalize_rowcount",
]
