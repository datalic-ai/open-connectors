"""Vertica driver session — the only module that touches ``vertica-python``.

The connector talks to a small session object (``query`` / ``rollback`` /
``close``) so its own logic — SQL composition, paging, catalog reads,
read-only enforcement — is testable with a fake session and no server.

Vertica enforces read-only itself: the session runs
``SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY`` at connect, so
every transaction on it refuses DML and DDL. Autocommit is off and the
connector rolls back after every statement. A statement timeout becomes a
session ``RUNTIMECAP`` for the duration of that statement.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

#: Makes every later transaction on the session read-only.
READ_ONLY_SESSION_SQL = "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"


class VerticaSession:
    """One ``vertica-python`` connection in a read-only session."""

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    def query(
        self,
        sql: str,
        params: list[Any] | None = None,
        max_rows: int | None = None,
        timeout_seconds: int | None = None,
    ) -> tuple[list[str], list[tuple]]:
        """Run ``sql``; return (column names, rows), at most ``max_rows`` rows."""
        cur = self._raw.cursor()
        try:
            if timeout_seconds:
                cur.execute(f"SET SESSION RUNTIMECAP '{int(timeout_seconds)} SECONDS'")
            try:
                if params:
                    cur.execute(sql, list(params), use_prepared_statements=True)
                else:
                    cur.execute(sql)
                if not cur.description:
                    return [], []
                columns = [d[0] for d in cur.description]
                rows = cur.fetchmany(max_rows) if max_rows else cur.fetchall()
                return columns, [tuple(r) for r in rows]
            finally:
                if timeout_seconds:
                    try:
                        cur.execute("SET SESSION RUNTIMECAP NONE")
                    except Exception as e:  # noqa: BLE001 — cap stays until the next reset
                        logger.warning("[vertica] RUNTIMECAP reset failed: %s", e, exc_info=True)
        finally:
            cur.close()

    def rollback(self) -> None:
        """End the current transaction."""
        self._raw.rollback()

    def close(self) -> None:
        """Close the connection."""
        self._raw.close()


def open_session(config: dict[str, Any]) -> VerticaSession:
    """Open a Vertica connection whose transactions are read-only."""
    import vertica_python

    info: dict[str, Any] = {
        "host": config.get("host", "localhost"),
        "port": int(config.get("port", 5433)),
        "user": config.get("username") or config.get("user") or "",
        "password": (config.get("password") or "").strip(),
        "database": config.get("database", ""),
        "autocommit": False,
        "connection_timeout": int(config.get("connect_timeout", 10)),
    }
    if config.get("tlsmode"):
        info["tlsmode"] = str(config["tlsmode"])
    if config.get("workload"):
        info["workload"] = str(config["workload"])
    raw = vertica_python.connect(**info)
    cur = raw.cursor()
    cur.execute(READ_ONLY_SESSION_SQL)
    if config.get("search_path"):
        from datalic_db_core.security import validate_identifier

        path = [validate_identifier(p.strip(), "search_path entry")
                for p in str(config["search_path"]).split(",") if p.strip()]
        cur.execute("SET SEARCH_PATH TO " + ", ".join(f'"{p}"' for p in path))
    cur.close()
    raw.commit()
    return VerticaSession(raw)


__all__ = ["READ_ONLY_SESSION_SQL", "VerticaSession", "open_session"]
