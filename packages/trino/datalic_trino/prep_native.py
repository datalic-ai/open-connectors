"""Tier 2 native-script surface for Trino.

Trino's transaction support is catalog-dependent — Hive / Iceberg
honor ``START TRANSACTION`` / ``ROLLBACK`` faithfully; other
catalogs treat them as no-ops or errors. We use ``START TRANSACTION``
for the preview path and let the underlying catalog enforce
durability semantics. If a catalog rejects the transaction
control, the agent gets a clean error and falls back to
``exec_trino``.

  - ``script_language``           — ``"sql"``
  - ``supports_native_script``    — True
  - ``preview_native_script(...)``— sqlglot-validates (trino dialect),
                                    runs in START TRANSACTION…ROLLBACK,
                                    captures rows-affected from
                                    cursor.rowcount (best-effort)
  - ``apply_native_script(...)``  — re-validates from scratch,
                                    runs for real
  - ``install_schema_validators(...)``
                                  — uses the tighter validator-script
                                    allowlist (CREATE [UNIQUE] INDEX
                                    today; Trino's index support is
                                    catalog-dependent)

trino-python-client is synchronous; every native call goes through
``asyncio.to_thread`` to keep the async surface honest.
``cursor.rowcount`` is ``-1`` on many DML paths (Trino's PEP-249
driver doesn't always populate it); ``_normalize_rowcount`` surfaces
that as ``None``.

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
    """Trino's PEP-249 driver returns -1 when rowcount is not
    populated (which is most DML paths). Surface as None rather
    than a misleading 0."""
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


class TrinoPrepNativeMixin:
    """Trino implementation of the PrepNativeMixin Protocol.

    Mixed into ``TrinoConnector``. Expects ``self._conn`` (a sync
    ``trino.dbapi.Connection``).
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
        validated = validate_sql_script(script, dialect="trino")

        if getattr(self, "_conn", None) is None:
            await self.connect()  # type: ignore[attr-defined]

        def _work() -> Dict[str, Any]:
            rows_affected: Optional[int] = None
            sample_rows: List[Dict[str, Any]] = []
            notes: List[str] = []
            cur = self._conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute("START TRANSACTION")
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
        validated = validate_sql_script(script, dialect="trino")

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
        validated = validate_schema_validator_script(script, dialect="trino")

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
    "TrinoPrepNativeMixin",
    "_normalize_rowcount",
]
