"""Firebird driver session — the only module that touches ``firebird-driver``.

The connector talks to a small session object (``query`` / ``rollback`` /
``close`` / ``plan``) so its own logic — SQL composition, paging, catalog
reads, read-only enforcement — is testable with a fake session and no
Firebird server.

Firebird enforces read-only itself: every transaction this session starts
uses a transaction parameter block with access mode READ, so the server
refuses any write (``attempted update during read-only transaction``),
including writes made inside a selectable stored procedure. The connector
also rolls back after every statement.

``firebird-driver`` loads the native Firebird client library
(``libfbclient``) — install the Firebird client package on the host, or
point the ``client_library`` connection field at the library file.
"""

from __future__ import annotations

import datetime
import logging
from typing import Any

logger = logging.getLogger(__name__)


def build_dsn(config: dict[str, Any]) -> str:
    """Return the ``host/port:database`` DSN for ``config``."""
    database = str(config.get("database") or "")
    if not database:
        raise ValueError("Firebird connection needs 'database' (a path or alias on the server)")
    host = str(config.get("host") or "")
    if not host:
        return database  # embedded / local
    return f"{host}/{int(config.get('port', 3050))}:{database}"


class FirebirdSession:
    """One ``firebird-driver`` connection whose transactions are read-only."""

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    def _cursor_execute(self, sql: str, params: list[Any] | None, timeout_seconds: int | None):
        cur = self._raw.cursor()
        if timeout_seconds:
            stmt = cur.prepare(sql)
            stmt.timeout = datetime.timedelta(seconds=int(timeout_seconds))
            cur.execute(stmt, params or None)
        else:
            cur.execute(sql, params or None)
        return cur

    def query(
        self,
        sql: str,
        params: list[Any] | None = None,
        max_rows: int | None = None,
        timeout_seconds: int | None = None,
    ) -> tuple[list[str], list[tuple]]:
        """Run ``sql``; return (column names, rows), at most ``max_rows`` rows."""
        cur = self._cursor_execute(sql, params, timeout_seconds)
        try:
            if not cur.description:
                return [], []
            columns = [d[0] for d in cur.description]
            rows = cur.fetchmany(max_rows) if max_rows else cur.fetchall()
            return columns, [tuple(r) for r in rows]
        finally:
            cur.close()

    def plan(self, sql: str) -> str:
        """The optimizer plan for ``sql``, from preparing it (it is not executed)."""
        cur = self._raw.cursor()
        try:
            return str(cur.prepare(sql).plan or "")
        finally:
            cur.close()

    def rollback(self) -> None:
        """End the current transaction."""
        self._raw.rollback()

    def close(self) -> None:
        """Close the connection."""
        self._raw.close()


def open_session(config: dict[str, Any]) -> FirebirdSession:
    """Open a Firebird connection whose transactions are read-only."""
    from firebird.driver import (
        DefaultAction,
        Isolation,
        TraAccessMode,
        connect,
        driver_config,
        tpb,
    )

    if config.get("client_library"):
        driver_config.fb_client_library.value = str(config["client_library"])
    raw = connect(
        build_dsn(config),
        user=config.get("username") or config.get("user"),
        password=(config.get("password") or "").strip(),
        role=config.get("role"),
        charset=config.get("charset", "UTF8"),
    )
    raw.main_transaction.default_tpb = tpb(Isolation.SNAPSHOT, access_mode=TraAccessMode.READ)
    raw.main_transaction.default_action = DefaultAction.ROLLBACK
    return FirebirdSession(raw)


__all__ = ["FirebirdSession", "build_dsn", "open_session"]
