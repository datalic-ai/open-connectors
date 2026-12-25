"""Exasol driver session — the only module that touches ``pyexasol``.

The connector talks to a small session object (``query`` / ``rollback`` /
``close``) so its own logic — SQL composition, paging, catalog reads,
read-only enforcement — is testable with a fake session and no server.

Exasol has no read-only transaction mode. Autocommit is off and the
connector rolls back after every statement, so whatever a statement
changed (Exasol DDL is transactional too) is undone before the connection
is reused; a SELECT-only user is the other half (see README).
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def to_pyexasol(sql: str, params: list[Any] | None) -> tuple[str, dict[str, Any] | None]:
    """Turn ``?`` markers into pyexasol's ``{pN}`` (safely quoted literal) fields."""
    if not params:
        return sql, None
    if "{" in sql or "}" in sql:
        raise ValueError("parameterised Exasol SQL may not contain braces")
    parts = sql.split("?")
    if len(parts) - 1 != len(params):
        raise ValueError(f"expected {len(parts) - 1} parameters, got {len(params)}")
    out = parts[0]
    values: dict[str, Any] = {}
    for i, (value, tail) in enumerate(zip(params, parts[1:])):
        out += f"{{p{i}}}" + tail
        values[f"p{i}"] = value
    return out, values


class ExasolSession:
    """One ``pyexasol`` connection, autocommit off."""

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
        text, values = to_pyexasol(sql, params)
        if timeout_seconds:
            self._raw.set_query_timeout(int(timeout_seconds))
        try:
            stmt = self._raw.execute(text, values) if values else self._raw.execute(text)
            try:
                columns = (list(stmt.column_names())
                           if getattr(stmt, "result_type", "resultSet") == "resultSet" else [])
                if not columns:
                    return [], []
                rows = stmt.fetchmany(max_rows) if max_rows else stmt.fetchall()
                return columns, [tuple(r) for r in rows]
            finally:
                stmt.close()
        finally:
            if timeout_seconds:
                self._raw.set_query_timeout(0)

    def rollback(self) -> None:
        """End the current transaction, undoing anything it changed."""
        self._raw.rollback()

    def close(self) -> None:
        """Close the connection."""
        self._raw.close()


def open_session(config: dict[str, Any]) -> ExasolSession:
    """Open an Exasol connection with autocommit off."""
    import pyexasol

    kwargs: dict[str, Any] = {
        "dsn": f"{config.get('host', 'localhost')}:{int(config.get('port', 8563))}",
        "user": config.get("username") or config.get("user") or "",
        "password": (config.get("password") or "").strip(),
        "autocommit": False,
        "encryption": bool(config.get("encryption", True)),
        "fetch_dict": False,
        "compression": bool(config.get("compression", False)),
    }
    if config.get("schema"):
        kwargs["schema"] = str(config["schema"])
    if "websocket_sslopt" in config:
        kwargs["websocket_sslopt"] = config["websocket_sslopt"]
    raw = pyexasol.connect(**kwargs)
    return ExasolSession(raw)


__all__ = ["ExasolSession", "open_session", "to_pyexasol"]
