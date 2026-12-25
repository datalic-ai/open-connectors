"""SAP HANA driver session — the only module that touches ``hdbcli``.

The connector talks to a small session object (``query`` / ``rollback`` /
``close``) so its own logic — SQL composition, paging, catalog reads,
read-only enforcement — is testable with a fake session and no server.

HANA enforces read-only itself: autocommit is off, and every transaction
this session runs starts with ``SET TRANSACTION READ ONLY``, so the server
refuses any write in it. The connector rolls back after every statement,
which also ends the read-only transaction so the next one starts fresh.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

#: First statement of every transaction on this session.
READ_ONLY_TRANSACTION_SQL = "SET TRANSACTION READ ONLY"


class HanaSession:
    """One ``hdbcli`` connection, autocommit off, read-only transactions."""

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    def query(
        self,
        sql: str,
        params: list[Any] | None = None,
        max_rows: int | None = None,
        timeout_seconds: int | None = None,
    ) -> tuple[list[str], list[tuple]]:
        """Run ``sql`` in a read-only transaction; return (columns, rows)."""
        cur = self._raw.cursor()
        try:
            cur.execute(READ_ONLY_TRANSACTION_SQL)
            if timeout_seconds:
                cur.setquerytimeout(int(timeout_seconds))
            if params:
                cur.execute(sql, list(params))
            else:
                cur.execute(sql)
            if not cur.description:
                return [], []
            columns = [d[0] for d in cur.description]
            rows = cur.fetchmany(max_rows) if max_rows else cur.fetchall()
            return columns, [tuple(r) for r in rows]
        finally:
            cur.close()

    def rollback(self) -> None:
        """End the current (read-only) transaction."""
        self._raw.rollback()

    def close(self) -> None:
        """Close the connection."""
        self._raw.close()


def open_session(config: dict[str, Any]) -> HanaSession:
    """Open a HANA connection with autocommit off."""
    from hdbcli import dbapi

    kwargs: dict[str, Any] = {
        "address": config.get("host", "localhost"),
        "port": int(config.get("port", 30015)),
        "user": config.get("username") or config.get("user") or "",
        "password": (config.get("password") or "").strip(),
        "encrypt": bool(config.get("encrypt", True)),
        "sslValidateCertificate": bool(config.get("ssl_validate_certificate", True)),
        "autocommit": False,
    }
    if config.get("database_name"):
        kwargs["databaseName"] = str(config["database_name"])
    if config.get("schema"):
        kwargs["currentSchema"] = str(config["schema"])
    raw = dbapi.connect(**kwargs)
    raw.setautocommit(False)
    return HanaSession(raw)


__all__ = ["HanaSession", "READ_ONLY_TRANSACTION_SQL", "open_session"]
