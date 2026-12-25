"""A fake driver session: records every statement, answers from a script."""

from __future__ import annotations

from typing import Any


class FakeSession:
    """Stands in for the driver session the connector talks to.

    ``responses`` maps a substring of the SQL to ``(columns, rows)``; the
    first matching entry answers. Unmatched statements return no rows.
    """

    def __init__(self, responses: list[tuple[str, tuple[list[str], list[tuple]]]] | None = None,
                 fail_on: str | None = None) -> None:
        self.responses = responses or []
        self.fail_on = fail_on
        self.calls: list[tuple[str, Any, Any, Any]] = []
        self.rollbacks = 0
        self.closed = False

    def query(self, sql, params=None, max_rows=None, timeout_seconds=None):
        self.calls.append((sql, params, max_rows, timeout_seconds))
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError(f"fake failure on {self.fail_on}")
        for needle, (cols, rows) in self.responses:
            if needle in sql:
                return list(cols), list(rows)[: max_rows if max_rows else None]
        return [], []

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True

    @property
    def sqls(self) -> list[str]:
        return [c[0] for c in self.calls]
