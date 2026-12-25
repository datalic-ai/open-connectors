"""SQL Server execute_session_context — tenancy delegated to the database's
own Row-Level Security policies via SESSION_CONTEXT.

No live DB: the dedicated connection is stubbed and the tests assert on the
recorded call sequence. The guarantees pinned here:

- the tenant value is set via ``EXEC sp_set_session_context @key=?,
  @value=?, @read_only=1`` with the key and value as BOUND PARAMETERS
  (never spliced into the SQL text), and the query runs on the SAME
  dedicated session, immediately after — so the customer's security-policy
  predicates reading ``SESSION_CONTEXT(N'<key>')`` see the subject for
  exactly this call;
- the session is dedicated (acquired outside the shared pool) and closed
  before the call returns — even when the query fails — because
  ``@read_only=1`` makes the value immutable for the session's lifetime
  and a pooled session could never be rebound for the next tenant;
- a malformed context key, an unsafe subject, a write query, and a
  non-string query are all refused before anything reaches the database
  (fail closed);
- ``max_rows`` is respected the same way ``execute`` respects it (TOP
  injection + truncation flag).
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import AccessDenied
from datalic_sqlserver.connector import SQLServerConnector


def _run(coro):
    return asyncio.run(coro)


class _FakeCursor:
    def __init__(self, log: list, columns: list, rows: list, fail_query: bool) -> None:
        self._log = log
        self._columns = columns
        self._rows = rows
        self._fail_query = fail_query
        self.description = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql: str, *params):
        self._log.append(("execute", sql, params))
        if sql.startswith("EXEC "):
            self.description = None
            return
        if self._fail_query:
            raise RuntimeError("boom")
        self.description = [(c,) for c in self._columns]

    async def fetchall(self):
        self._log.append(("fetchall",))
        return self._rows


class _FakeDedicatedConn:
    def __init__(self, log: list, columns: list, rows: list, fail_query: bool) -> None:
        self._log = log
        self._columns = columns
        self._rows = rows
        self._fail_query = fail_query
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._log, self._columns, self._rows, self._fail_query)

    async def close(self):
        self._log.append(("close",))
        self.closed = True


class _Recorder(SQLServerConnector):
    """Connector with the dedicated-connection seam stubbed out."""

    def __init__(self, columns=(), rows=(), fail_query=False) -> None:
        super().__init__({"schema": "dbo"})
        self.log: list = []
        self.dedicated = _FakeDedicatedConn(
            self.log, list(columns), list(rows), fail_query
        )

    async def _acquire_dedicated_connection(self):
        self.log.append(("acquire",))
        return self.dedicated


def test_set_context_is_parameter_bound_and_runs_before_the_query():
    conn = _Recorder(columns=["id"], rows=[(1,)])

    _run(conn.execute_session_context(
        "SELECT TOP 5 id FROM orders",
        subject="42",
        context_key="tenant_id",
    ))

    # Exact sequence on ONE dedicated session: acquire, set context, run
    # the query, fetch, close. Nothing else touches the database.
    assert [entry[0] for entry in conn.log] == [
        "acquire", "execute", "execute", "fetchall", "close",
    ]

    _, set_sql, set_params = conn.log[1]
    # Parameter-bound with @read_only=1: the key and subject travel as
    # bind parameters, never spliced into the statement text.
    assert set_sql == (
        "EXEC sp_set_session_context @key=?, @value=?, @read_only=1"
    )
    assert set_params == ("tenant_id", "42")

    _, query_sql, query_params = conn.log[2]
    assert query_sql == "SELECT TOP 5 id FROM orders"
    assert query_params == ()


def test_dedicated_session_is_closed_after_the_call():
    conn = _Recorder(columns=["id"], rows=[(1,)])
    _run(conn.execute_session_context(
        "SELECT TOP 5 id FROM orders", subject="42", context_key="tenant_id"
    ))
    assert conn.dedicated.closed is True
    assert conn.log[-1] == ("close",)


def test_dedicated_session_is_closed_even_when_the_query_fails():
    # @read_only=1 pins the context for the session's lifetime; the session
    # must die with the call on the error path too, or the context leaks.
    conn = _Recorder(columns=["id"], rows=[(1,)], fail_query=True)
    with pytest.raises(RuntimeError, match="boom"):
        _run(conn.execute_session_context(
            "SELECT TOP 5 id FROM orders", subject="42", context_key="tenant_id"
        ))
    assert conn.dedicated.closed is True


def test_bad_context_key_is_refused_before_touching_the_db():
    conn = _Recorder()
    for bad in (
        "tenant id",            # whitespace
        "tenant-id",            # punctuation outside the identifier shape
        "42tenant",             # leading digit
        "tenant_id; DROP",      # statement punctuation
        "app.tenant_id",        # dotted — SESSION_CONTEXT keys are plain
        "[tenant_id]",          # quoting is not accepted, only validated
        "",                     # empty
    ):
        with pytest.raises(ValueError, match="context_key"):
            _run(conn.execute_session_context(
                "SELECT 1", subject="42", context_key=bad
            ))
    assert conn.log == []


def test_bad_subject_is_refused_before_touching_the_db():
    conn = _Recorder()
    with pytest.raises(AccessDenied):
        _run(conn.execute_session_context(
            "SELECT 1", subject="42'; DROP TABLE orders; --",
            context_key="tenant_id",
        ))
    assert conn.log == []


def test_write_query_is_refused_before_touching_the_db():
    conn = _Recorder()
    with pytest.raises(ReadOnlyViolationError):
        _run(conn.execute_session_context(
            "DELETE FROM orders", subject="42", context_key="tenant_id"
        ))
    assert conn.log == []


def test_sqlserver_write_bypass_surface_is_refused():
    # The same SQL Server-specific surfaces the connector's read-only
    # guard blocks (EXEC of a stored proc) stay blocked on this path — a
    # caller cannot smuggle its own sp_set_session_context into the query.
    conn = _Recorder()
    with pytest.raises(ReadOnlyViolationError):
        _run(conn.execute_session_context(
            "EXEC sp_set_session_context @key=N'tenant_id', @value=N'99'",
            subject="42", context_key="tenant_id",
        ))
    assert conn.log == []


def test_non_string_query_is_refused():
    conn = _Recorder()
    with pytest.raises(ValueError, match="SQL query string"):
        _run(conn.execute_session_context(
            [{"$match": {}}], subject="42", context_key="tenant_id"
        ))
    assert conn.log == []


def test_max_rows_injects_top_like_execute_does():
    conn = _Recorder(columns=["id"], rows=[(i,) for i in range(3)])

    _run(conn.execute_session_context(
        "SELECT id FROM orders", subject="42",
        context_key="tenant_id", max_rows=7,
    ))

    _, query_sql, _ = conn.log[2]
    assert query_sql == "SELECT TOP 8 id FROM orders"


def test_overflow_rows_are_truncated_and_flagged():
    conn = _Recorder(columns=["id"], rows=[(i,) for i in range(4)])

    out = _run(conn.execute_session_context(
        "SELECT id FROM orders", subject="42",
        context_key="tenant_id", max_rows=3,
    ))

    assert out.truncated is True
    assert out.row_count == 3
    assert len(out.rows) == 3


def test_result_shape_matches_execute():
    conn = _Recorder(columns=["id", "total"], rows=[(1, 9)])

    out = _run(conn.execute_session_context(
        "SELECT TOP 5 id, total FROM orders",
        subject="42", context_key="tenant_id",
    ))

    assert out.columns == ["id", "total"]
    assert out.rows == [{"id": 1, "total": 9}]
    assert out.database_type == "sqlserver"
    assert out.truncated is False
