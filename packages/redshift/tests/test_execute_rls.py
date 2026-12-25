"""Redshift execute_rls — tenancy delegated to the database's own RLS.

No live DB: the pool/connection is stubbed and the tests assert on the
recorded call sequence. The guarantees pinned here:

- the tenant session variable is set via ``SELECT set_config($1, $2, true)``
  with the variable name and subject as BOUND PARAMETERS (never spliced
  into the SQL text), ``is_local=true`` (SET LOCAL semantics), and inside
  the SAME transaction as the query — so the setting dies with the
  transaction and a pooled connection can never leak one tenant's context
  into another's query;
- a malformed tenant variable name, an unsafe subject, and a write query
  are all refused before anything reaches the database (fail closed) —
  including Redshift-specific write surfaces (COPY, UNLOAD, CALL) the
  cross-dialect keyword guard cannot catch;
- ``max_rows`` is respected the same way ``execute`` respects it (LIMIT
  wrap + truncation flag).
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import AccessDenied
from datalic_redshift.connector import RedshiftConnector


def _run(coro):
    return asyncio.run(coro)


class _FakeTransaction:
    def __init__(self, log: list) -> None:
        self._log = log

    async def __aenter__(self):
        self._log.append(("txn", "begin"))
        return self

    async def __aexit__(self, *exc):
        self._log.append(("txn", "end"))
        return False


class _FakeConn:
    def __init__(self, log: list, rows: list) -> None:
        self._log = log
        self._rows = rows

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction(self._log)

    async def fetchval(self, sql: str, *args):
        self._log.append(("fetchval", sql, args))
        return None

    async def fetch(self, sql: str, *args):
        self._log.append(("fetch", sql, args))
        return self._rows

    async def execute(self, sql: str, *args):
        self._log.append(("execute", sql, args))


class _FakeAcquire:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *exc):
        return False


class _FakePool:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    def acquire(self) -> _FakeAcquire:
        return _FakeAcquire(self._conn)


def _connector(rows: list | None = None) -> tuple[RedshiftConnector, list]:
    log: list = []
    conn = RedshiftConnector({"schema": "public"})
    conn._pool = _FakePool(_FakeConn(log, rows if rows is not None else []))
    return conn, log


def test_set_config_is_parameter_bound_local_and_in_the_same_transaction():
    conn, log = _connector(rows=[{"id": 1}])

    _run(conn.execute_rls(
        "SELECT id FROM orders LIMIT 5",
        subject="42",
        tenant_guc="app.tenant_id",
    ))

    # Exact sequence: transaction opens, set_config runs, the query runs,
    # the transaction ends. Nothing runs outside the transaction.
    assert [entry[0] for entry in log] == ["txn", "fetchval", "fetch", "txn"]
    assert log[0] == ("txn", "begin")
    assert log[-1] == ("txn", "end")

    _, set_sql, set_args = log[1]
    # Parameter-bound with is_local=true: the variable name and subject
    # travel as bind parameters, never spliced into the statement text.
    assert set_sql == "SELECT set_config($1, $2, true)"
    assert set_args == ("app.tenant_id", "42")

    _, query_sql, query_args = log[2]
    assert query_sql == "SELECT id FROM orders LIMIT 5"
    assert query_args == ()


def test_bad_tenant_guc_is_refused_before_touching_the_db():
    conn, log = _connector()
    for bad in (
        "tenant_id",                    # undotted — could hit a server setting
        "app.tenant_id; drop table x",  # statement punctuation
        "App.Tenant_Id",                # uppercase outside the strict shape
        "app.tenant id",                # whitespace
        "app.",                         # missing second part
        "",                             # empty
    ):
        with pytest.raises(ValueError, match="tenant_guc"):
            _run(conn.execute_rls(
                "SELECT 1", subject="42", tenant_guc=bad
            ))
    assert log == []


def test_bad_subject_is_refused_before_touching_the_db():
    conn, log = _connector()
    with pytest.raises(AccessDenied):
        _run(conn.execute_rls(
            "SELECT 1", subject="42'; DROP TABLE orders; --",
            tenant_guc="app.tenant_id",
        ))
    assert log == []


def test_write_query_is_refused_before_touching_the_db():
    conn, log = _connector()
    with pytest.raises(ReadOnlyViolationError):
        _run(conn.execute_rls(
            "DELETE FROM orders", subject="42", tenant_guc="app.tenant_id"
        ))
    assert log == []


def test_redshift_specific_write_surface_is_refused():
    # The same Redshift-specific surfaces the plain read path blocks
    # (COPY, UNLOAD, CALL — invisible to the cross-dialect keyword guard)
    # stay blocked on the RLS path.
    conn, log = _connector()
    for sql in (
        "UNLOAD ('SELECT * FROM orders') TO 's3://bucket/x'",
        "COPY orders FROM 's3://bucket/x'",
        "CALL refresh_orders()",
    ):
        with pytest.raises(ReadOnlyViolationError):
            _run(conn.execute_rls(
                sql, subject="42", tenant_guc="app.tenant_id"
            ))
    assert log == []


def test_non_string_query_is_refused():
    conn, log = _connector()
    with pytest.raises(ValueError, match="SQL query string"):
        _run(conn.execute_rls(
            [{"$match": {}}], subject="42", tenant_guc="app.tenant_id"
        ))
    assert log == []


def test_max_rows_wraps_the_query_like_execute_does():
    conn, log = _connector(rows=[{"id": i} for i in range(3)])

    _run(conn.execute_rls(
        "SELECT id FROM orders", subject="42",
        tenant_guc="app.tenant_id", max_rows=7,
    ))

    _, query_sql, _ = log[2]
    assert query_sql == "SELECT id FROM orders\nLIMIT 8"


def test_overflow_rows_are_truncated_and_flagged():
    conn, _log = _connector(rows=[{"id": i} for i in range(4)])

    out = _run(conn.execute_rls(
        "SELECT id FROM orders", subject="42",
        tenant_guc="app.tenant_id", max_rows=3,
    ))

    assert out.truncated is True
    assert out.row_count == 3
    assert len(out.rows) == 3


def test_result_shape_matches_execute():
    conn, _log = _connector(rows=[{"id": 1, "total": 9}])

    out = _run(conn.execute_rls(
        "SELECT id, total FROM orders LIMIT 5",
        subject="42", tenant_guc="app.tenant_id",
    ))

    assert out.columns == ["id", "total"]
    assert out.rows == [{"id": 1, "total": 9}]
    assert out.database_type == "redshift"
    assert out.truncated is False
