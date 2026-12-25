"""Tests for RedshiftPrepNativeMixin.

Mirror of datalic-postgresql's test_prep_native.py — Redshift speaks
the Postgres wire protocol via asyncpg, so the connector-side stubs
and assertions are identical apart from the dialect tag.

Walker logic + allowlist tests live in datalic-db-core (73 cases).

Refs:
  Companion: datalic-ai/datalic-postgresql#5 (parallel wiring)
             datalic-ai/datalic-db-core#42 (driver fan-out tracking)
  Tracking: P2
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any, List, Optional

import pytest

from datalic_db_core.prep_native import NativeScriptError
from datalic_redshift import RedshiftConnector
from datalic_redshift.prep_native import (
    RedshiftPrepNativeMixin,
    _parse_command_tag_rowcount,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Stub asyncpg pool / connection / transaction
# ---------------------------------------------------------------------


class _StubTransaction:
    def __init__(self):
        self.started = False
        self.committed = False
        self.rolled_back = False

    async def start(self):
        self.started = True

    async def commit(self):
        self.committed = True

    async def rollback(self):
        self.rolled_back = True


class _StubConn:
    def __init__(
        self,
        *,
        fetch_responses: Optional[List[List[Any]]] = None,
        execute_responses: Optional[List[str]] = None,
    ):
        self._fetch_responses = list(fetch_responses or [])
        self._execute_responses = list(execute_responses or [])
        self.queries: List[str] = []
        self.last_transaction: Optional[_StubTransaction] = None

    async def fetch(self, query: str, *params) -> List[Any]:
        self.queries.append(query)
        if not self._fetch_responses:
            return []
        return self._fetch_responses.pop(0)

    async def execute(self, query: str, *args) -> str:
        self.queries.append(query)
        if not self._execute_responses:
            return ""
        return self._execute_responses.pop(0)

    def transaction(self) -> _StubTransaction:
        self.last_transaction = _StubTransaction()
        return self.last_transaction


class _StubPool:
    def __init__(self, conn: _StubConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


def _make_connector(
    *,
    fetch_responses: Optional[List[List[Any]]] = None,
    execute_responses: Optional[List[str]] = None,
) -> RedshiftConnector:
    c = RedshiftConnector({"database": "dev", "schema": "public"})
    c._pool = _StubPool(
        _StubConn(
            fetch_responses=fetch_responses,
            execute_responses=execute_responses,
        )
    )
    return c


# ---------------------------------------------------------------------
# Mixin composition + Protocol fields
# ---------------------------------------------------------------------


def test_connector_composes_prep_native_mixin():
    assert issubclass(RedshiftConnector, RedshiftPrepNativeMixin)


def test_protocol_fields_set():
    c = RedshiftConnector({"database": "dev"})
    assert c.script_language == "sql"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = RedshiftConnector({"database": "dev"})
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# preview_native_script — happy paths
# ---------------------------------------------------------------------


def test_preview_select_returns_sample_rows():
    rows = [{"id": i, "name": f"row{i}"} for i in range(5)]
    c = _make_connector(fetch_responses=[rows])

    res = _run(c.preview_native_script(
        script="SELECT * FROM orders WHERE total > 100",
    ))

    assert res["statement_type"] == "SELECT"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected_estimate"] is None
    assert len(res["sample_rows"]) == 5
    assert res["language"] == "sql"


def test_preview_select_truncates_sample_at_10_rows():
    rows = [{"id": i} for i in range(50)]
    c = _make_connector(fetch_responses=[rows])

    res = _run(c.preview_native_script(script="SELECT * FROM orders"))

    assert len(res["sample_rows"]) == 10
    assert any("truncated" in n for n in res["notes"])


def test_preview_update_captures_rows_affected_from_command_tag():
    c = _make_connector(execute_responses=["UPDATE 42"])

    res = _run(c.preview_native_script(
        script="UPDATE orders SET status='archived' WHERE id < 100",
    ))

    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["has_where_clause"] is True
    assert res["rows_affected_estimate"] == 42


def test_preview_delete_captures_rows_affected():
    c = _make_connector(execute_responses=["DELETE 3"])

    res = _run(c.preview_native_script(
        script="DELETE FROM orders WHERE created_at < '2020-01-01'",
    ))

    assert res["statement_type"] == "DELETE"
    assert res["rows_affected_estimate"] == 3


def test_preview_insert_captures_rows_affected():
    """Redshift uses the same `INSERT oid count` command-tag shape
    as Postgres (count is the last token)."""
    c = _make_connector(execute_responses=["INSERT 0 7"])

    res = _run(c.preview_native_script(
        script="INSERT INTO archive (id, payload) VALUES (1, 'x')",
    ))

    assert res["statement_type"] == "INSERT"
    assert res["rows_affected_estimate"] == 7


# ---------------------------------------------------------------------
# preview_native_script — transaction discipline
# ---------------------------------------------------------------------


def test_preview_always_rolls_back_for_select():
    rows = [{"id": 1}]
    c = _make_connector(fetch_responses=[rows])

    _run(c.preview_native_script(script="SELECT * FROM t"))

    tr = c._pool._conn.last_transaction
    assert tr is not None
    assert tr.started is True
    assert tr.rolled_back is True
    assert tr.committed is False


def test_preview_always_rolls_back_for_update():
    c = _make_connector(execute_responses=["UPDATE 5"])

    _run(c.preview_native_script(
        script="UPDATE t SET x=1 WHERE id=1",
    ))

    tr = c._pool._conn.last_transaction
    assert tr.rolled_back is True
    assert tr.committed is False


# ---------------------------------------------------------------------
# preview_native_script — allowlist enforcement
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "script",
    [
        "DROP TABLE orders",
        "TRUNCATE TABLE orders",
        "GRANT SELECT ON orders TO bob",
        "ALTER TABLE orders ADD COLUMN x INT",
        "UPDATE orders SET x=1",
        "DELETE FROM orders",
        "SELECT 1; DROP TABLE orders;",
        "COPY orders FROM 's3://bucket/file.csv' WITH CSV",  # Redshift COPY
    ],
)
def test_preview_rejects_unsafe_scripts_before_db_call(script: str):
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.preview_native_script(script=script))

    assert c._pool._conn.last_transaction is None
    assert c._pool._conn.queries == []


# ---------------------------------------------------------------------
# apply_native_script
# ---------------------------------------------------------------------


def test_apply_select_does_not_open_transaction():
    rows = [{"id": 1}, {"id": 2}, {"id": 3}]
    c = _make_connector(fetch_responses=[rows])

    res = _run(c.apply_native_script(script="SELECT * FROM t"))

    assert res["success"] is True
    assert res["statement_type"] == "SELECT"
    assert res["rows_affected"] == 0
    assert res["rows_returned"] == 3
    assert c._pool._conn.last_transaction is None


def test_apply_update_returns_rows_affected():
    c = _make_connector(execute_responses=["UPDATE 12"])

    res = _run(c.apply_native_script(
        script="UPDATE orders SET status='x' WHERE id<100",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "UPDATE"
    assert res["target_tables"] == ["orders"]
    assert res["rows_affected"] == 12


def test_apply_revalidates_allowlist_independently_of_preview():
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.apply_native_script(script="DROP TABLE orders"))


# ---------------------------------------------------------------------
# install_schema_validators
# ---------------------------------------------------------------------


def test_install_schema_validator_accepts_create_index():
    c = _make_connector(execute_responses=[""])

    res = _run(c.install_schema_validators(
        script="CREATE INDEX idx_orders_status ON orders(status)",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "CREATE INDEX"


def test_install_schema_validator_accepts_unique_index():
    c = _make_connector(execute_responses=[""])

    res = _run(c.install_schema_validators(
        script="CREATE UNIQUE INDEX idx_email ON customers(email)",
    ))

    assert res["success"] is True


@pytest.mark.parametrize(
    "script",
    [
        "CREATE TABLE x (id INT)",
        "DROP TABLE orders",
        "ALTER TABLE orders ADD COLUMN x INT",
        "SELECT 1",
        "UPDATE orders SET x=1 WHERE id=1",
    ],
)
def test_install_schema_validator_rejects_outside_allowlist(script: str):
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.install_schema_validators(script=script))

    assert c._pool._conn.queries == []


# ---------------------------------------------------------------------
# _parse_command_tag_rowcount — pure helper
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "tag,expected",
    [
        ("UPDATE 5", 5),
        ("DELETE 3", 3),
        ("INSERT 0 7", 7),
        ("INSERT 0 0", 0),
        ("SELECT 12", 12),
        ("UPDATE 0", 0),
        ("", None),
        ("DO", None),
        ("CREATE INDEX", None),
        ("BEGIN", None),
    ],
)
def test_parse_command_tag_rowcount(tag: str, expected):
    assert _parse_command_tag_rowcount(tag) == expected
