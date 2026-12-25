"""Informix driver session — the only module that touches ``ibm_db``.

Informix is reached over DRDA (the server's ``drsoctcp`` listener, port
9089 by default) with IBM's ``ibm_db`` driver, whose wheel bundles the
client — no Informix Client SDK, no ODBC driver manager, no JDBC. The
native Informix drivers (``IfxPy``, ``informixdb``) need the Client SDK,
which has no macOS / arm64 build and is not pip-installable.

The connector talks to a small session object (``query`` / ``rollback`` /
``close``) so its own logic — SQL composition, paging, catalog reads,
read-only enforcement — is testable with a fake session and no Informix server.

Every session runs with autocommit OFF and the connector rolls back after
each statement: whatever a statement changed is undone before the
connection is reused (in a database created WITH LOG — an unlogged
database cannot roll back, which is why the README requires a SELECT-only
user). That is the database-side half of the read-only promise; the
parser guard is the other half.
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
    """Return the DRDA connection string for ``config``."""
    parts = [
        f"DATABASE={_conn_value(config.get('database', ''), 'database')}",
        f"HOSTNAME={_conn_value(config.get('host', 'localhost'), 'host')}",
        f"PORT={int(config.get('port', 9089))}",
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
    return ";".join(parts) + ";"


class InformixSession:
    """One ``ibm_db`` DRDA connection to Informix, autocommit off."""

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


def open_session(config: dict[str, Any]) -> InformixSession:
    """Open an Informix DRDA connection for ``config`` with autocommit off."""
    import ibm_db

    raw = ibm_db.connect(build_connection_string(config), "", "")
    ibm_db.autocommit(raw, ibm_db.SQL_AUTOCOMMIT_OFF)
    return InformixSession(raw, ibm_db)


__all__ = ["InformixSession", "build_connection_string", "open_session"]
