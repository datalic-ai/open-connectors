"""Teradata driver session — the only module that touches ``teradatasql``.

The connector talks to a small session object (``query`` / ``rollback`` /
``close``) so its own logic — SQL composition, paging, catalog reads,
read-only enforcement — is testable with a fake session and no server.

Teradata has no read-only transaction mode. Autocommit is turned off and
the connector rolls back after every statement, so whatever a statement
changed is undone before the connection is reused; a SELECT-only user is
the other half (see README).
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


class TeradataSession:
    """One ``teradatasql`` connection, autocommit off."""

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    def query(
        self,
        sql: str,
        params: list[Any] | None = None,
        max_rows: int | None = None,
        timeout_seconds: int | None = None,
    ) -> tuple[list[str], list[tuple]]:
        """Run ``sql``; return (column names, rows), at most ``max_rows`` rows.

        ``timeout_seconds`` is not applied by the driver; Teradata limits
        query run time through workload management (TASM) rules on the user.
        """
        cur = self._raw.cursor()
        try:
            cur.execute(sql, list(params) if params else None)
            if not cur.description:
                return [], []
            columns = [d[0] for d in cur.description]
            rows = cur.fetchmany(max_rows) if max_rows else cur.fetchall()
            return columns, [tuple(r) for r in rows]
        finally:
            cur.close()

    def rollback(self) -> None:
        """End the current transaction, undoing anything it changed."""
        self._raw.rollback()

    def close(self) -> None:
        """Close the connection."""
        self._raw.close()


def open_session(config: dict[str, Any]) -> TeradataSession:
    """Open a Teradata connection with autocommit off."""
    import teradatasql

    params: dict[str, Any] = {
        "host": config.get("host", "localhost"),
        "dbs_port": str(int(config.get("port", 1025))),
        "user": config.get("username") or config.get("user") or "",
        "password": (config.get("password") or "").strip(),
        "encryptdata": "true" if config.get("encrypt_data", True) else "false",
    }
    for key in ("logmech", "database", "sslmode"):
        if config.get(key):
            params[key] = str(config[key])
    raw = teradatasql.connect(**params)
    raw.autocommit = False
    return TeradataSession(raw)


__all__ = ["TeradataSession", "open_session"]
