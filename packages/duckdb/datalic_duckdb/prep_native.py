"""Tier 2 native-script surface for DuckDB.

Implements the per-driver `PrepNativeMixin` Protocol the harness
expects (see ``datalic-db-core/datalic_db_core/prep_native.py``):

  - ``script_language``           — set to ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— validates via the shared sqlglot
                                    walker (duckdb dialect), runs in a
                                    transaction we ALWAYS roll back;
                                    captures rows-affected from the
                                    Count result DuckDB emits for DML
  - ``apply_native_script(...)``  — re-validates from scratch (defense
                                    in depth), runs for real
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX
                                    today)

The agent writes idiomatic DuckDB — ``CREATE OR REPLACE TABLE``,
``read_csv_auto``, list/struct types, etc. — and the walker passes it
verbatim. We don't parse-and-rewrite.

DuckDB's Python driver is synchronous. Every native call goes through
``asyncio.to_thread`` to keep the connector's async surface honest.

Rows-affected: for DML, DuckDB returns a single-column relation named
``Count`` with the row count. ``fetchone()[0]`` reliably extracts it.
DDL paths (CREATE INDEX) return no rows; we surface that as ``None``.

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


def _extract_dml_rowcount(cur: Any) -> Optional[int]:
    """For DuckDB DML, ``execute`` returns a relation with a single
    ``Count`` column. ``fetchone()[0]`` returns the row count.
    Everything else (DDL, no result) → None."""
    try:
        if not getattr(cur, "description", None):
            return None
        row = cur.fetchone()
        if row is None or not row:
            return None
        return int(row[0])
    except Exception as e:  # pragma: no cover — best-effort introspection
        logger.warning(
            "[DuckDBPrepNative._extract_dml_rowcount] could not read count: %s",
            e,
        )
        return None


def _row_to_dict(row: Any, description: Any) -> Dict[str, Any]:
    """DuckDB returns rows as tuples plus a separate ``description``
    list giving column names. Zip them into a dict."""
    cols = [d[0] for d in description] if description else []
    return dict(zip(cols, row))


class DuckDBPrepNativeMixin:
    """DuckDB implementation of the PrepNativeMixin Protocol.

    Mixed into ``DuckDBConnector`` alongside the read/write/prep
    mixins. Expects ``self._conn`` (a synchronous DuckDB connection).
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
        """Dry-run a script. Validates allowlist, runs inside a
        BEGIN…ROLLBACK so nothing persists. Returns rows-affected
        estimate and a small sample of returned rows (for SELECT).

        Raises:
            NativeScriptError on any allowlist violation.
        """
        validated = validate_sql_script(script, dialect="duckdb")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        rows_affected: Optional[int] = None
        sample_rows: List[Dict[str, Any]] = []
        notes: List[str] = []

        await asyncio.to_thread(self._conn.execute, "BEGIN")  # type: ignore[attr-defined]
        try:
            cur = await asyncio.to_thread(self._conn.execute, script)  # type: ignore[attr-defined]
            if validated.statement_type == "SELECT":
                fetched = await asyncio.to_thread(cur.fetchall)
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
                rows_affected = await asyncio.to_thread(_extract_dml_rowcount, cur)
        finally:
            # Always roll back the preview, regardless of outcome.
            await asyncio.to_thread(self._conn.execute, "ROLLBACK")  # type: ignore[attr-defined]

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
        validated = validate_sql_script(script, dialect="duckdb")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        cur = await asyncio.to_thread(self._conn.execute, script)  # type: ignore[attr-defined]

        if validated.statement_type == "SELECT":
            fetched = await asyncio.to_thread(cur.fetchall)
            return {
                "success": True,
                "statement_type": "SELECT",
                "target_tables": validated.target_tables,
                "rows_affected": 0,
                "rows_returned": len(fetched),
                "language": "sql",
            }

        rows_affected = await asyncio.to_thread(_extract_dml_rowcount, cur) or 0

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
        validated = validate_schema_validator_script(script, dialect="duckdb")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        await asyncio.to_thread(self._conn.execute, script)  # type: ignore[attr-defined]

        return {
            "success": True,
            "statement_type": validated.statement_type,
            "target_tables": validated.target_tables,
            "language": "sql",
        }


__all__ = [
    "DuckDBPrepNativeMixin",
    "_extract_dml_rowcount",
]
