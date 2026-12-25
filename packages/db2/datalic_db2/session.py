"""Db2 driver session — the only module that touches ``ibm_db``.

The connector talks to a small session object (``query`` / ``rollback`` /
``close``) so its own logic — SQL composition, paging, catalog reads,
read-only enforcement — is testable with a fake session and no Db2 server.

Every session runs with autocommit OFF and the connector rolls back after
each statement: whatever a statement changed (Db2 DDL is transactional
too) is undone before the connection is reused. That is the database-side
half of the read-only promise; the parser guard is the other half, and a
SELECT-only role is the third (see README).
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def _conn_value(value: Any, field: str) -> str:
    """Refuse values that would inject extra keywords into the connection string."""
    text = "" if value is None else str(value)
    if ";" in text or "{" in text or "}" in text:
        raise ValueError(f"Invalid character in {field}: ';', '{{' and '}}' are not allowed")
    return text


def build_connection_string(config: dict[str, Any]) -> str:
    """Return the Db2 CLI connection string for ``config``."""
    parts = [
        f"DATABASE={_conn_value(config.get('database', ''), 'database')}",
        f"HOSTNAME={_conn_value(config.get('host', 'localhost'), 'host')}",
        f"PORT={int(config.get('port', 50000))}",
        "PROTOCOL=TCPIP",
        f"UID={_conn_value(config.get('username') or config.get('user', ''), 'user')}",
        f"PWD={_conn_value((config.get('password') or '').strip(), 'password')}",
    ]
    if config.get("ssl"):
        parts.append("SECURITY=SSL")
        if config.get("ssl_server_certificate"):
            parts.append(
                f"SSLServerCertificate="
                f"{_conn_value(config['ssl_server_certificate'], 'ssl_server_certificate')}"
            )
    if config.get("current_schema"):
        parts.append(f"CURRENTSCHEMA={_conn_value(config['current_schema'], 'current_schema')}")
    return ";".join(parts) + ";"


class Db2Session:
    """One ``ibm_db`` connection, autocommit off."""

    def __init__(self, raw: Any, ibm_db: Any) -> None:
        self._raw = raw
        self._db = ibm_db

    def query(
        self,
        sql: str,
        params: list[Any] | None = None,
        max_rows: int | None = None,
        timeout_seconds: int | None = None,
    ) -> tuple[list[str], list[tuple]]:
        """Run ``sql``; return (column names, rows), at most ``max_rows`` rows."""
        options = {}
        if timeout_seconds:
            options[self._db.SQL_ATTR_QUERY_TIMEOUT] = int(timeout_seconds)
        stmt = self._db.prepare(self._raw, sql, options) if options else self._db.prepare(self._raw, sql)
        if params:
            self._db.execute(stmt, tuple(params))
        else:
            self._db.execute(stmt)
        n = self._db.num_fields(stmt) or 0
        columns = [self._db.field_name(stmt, i) for i in range(n)]
        rows: list[tuple] = []
        if n:
            while max_rows is None or len(rows) < max_rows:
                row = self._db.fetch_tuple(stmt)
                if not row:
                    break
                rows.append(tuple(row))
        self._db.free_stmt(stmt)
        return columns, rows

    def rollback(self) -> None:
        """End the current transaction, undoing anything it changed."""
        self._db.rollback(self._raw)

    def close(self) -> None:
        """Close the connection."""
        self._db.close(self._raw)


def open_session(config: dict[str, Any]) -> Db2Session:
    """Open a Db2 connection for ``config`` with autocommit off."""
    import ibm_db

    raw = ibm_db.connect(build_connection_string(config), "", "")
    ibm_db.autocommit(raw, ibm_db.SQL_AUTOCOMMIT_OFF)
    return Db2Session(raw, ibm_db)


__all__ = ["Db2Session", "build_connection_string", "open_session"]
