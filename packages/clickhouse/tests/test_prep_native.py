"""Tests for ClickHousePrepNativeMixin.

ClickHouse-specific behavior:
  - SELECT preview = run + sample (no transactional shape needed).
  - DML preview = EXPLAIN SYNTAX only + a clear note (ClickHouse
    doesn't support transactional rollback; ALTER UPDATE/DELETE are
    async mutations).

Refs:
  Companion: datalic-ai/datalic-postgresql#5 (parallel wiring)
             datalic-ai/datalic-db-core#42 (driver fan-out tracking)
  Tracking: P2
"""

from __future__ import annotations

import asyncio
from typing import Any, List, Optional, Tuple

import pytest

from datalic_db_core.prep_native import NativeScriptError
from datalic_clickhouse import ClickHouseConnector
from datalic_clickhouse.prep_native import ClickHousePrepNativeMixin


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Stub clickhouse_driver.Client
# ---------------------------------------------------------------------


class _StubClient:
    def __init__(
        self,
        *,
        execute_responses: Optional[List[Any]] = None,
        execute_with_column_types_responses: Optional[List[Tuple[List[Any], List[Any]]]] = None,
    ):
        self._execute_responses = list(execute_responses or [])
        self._exec_ct_responses = list(execute_with_column_types_responses or [])
        self.queries: List[str] = []

    def execute(self, query: str, *args, **kwargs):
        self.queries.append(query)
        if self._execute_responses:
            return self._execute_responses.pop(0)
        return []

    def execute_with_column_types(self, query: str, *args, **kwargs):
        self.queries.append(query)
        if self._exec_ct_responses:
            return self._exec_ct_responses.pop(0)
        return ([], [])


def _make_connector(
    *,
    execute_responses: Optional[List[Any]] = None,
    execute_with_column_types_responses: Optional[List[Tuple[List[Any], List[Any]]]] = None,
) -> ClickHouseConnector:
    c = ClickHouseConnector({"host": "localhost", "database": "default"})
    c._client = _StubClient(
        execute_responses=execute_responses,
        execute_with_column_types_responses=execute_with_column_types_responses,
    )
    return c


# ---------------------------------------------------------------------
# Mixin composition + Protocol fields
# ---------------------------------------------------------------------


def test_connector_composes_prep_native_mixin():
    assert issubclass(ClickHouseConnector, ClickHousePrepNativeMixin)


def test_protocol_fields_set():
    c = ClickHouseConnector({"host": "localhost"})
    assert c.script_language == "sql"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = ClickHouseConnector({"host": "localhost"})
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# preview_native_script — SELECT runs directly
# ---------------------------------------------------------------------


def test_preview_select_returns_sample_rows():
    rows = [(i, f"row{i}") for i in range(5)]
    col_meta = [("id", "Int32"), ("name", "String")]
    c = _make_connector(execute_with_column_types_responses=[(rows, col_meta)])

    res = _run(c.preview_native_script(
        script="SELECT * FROM orders WHERE total > 100",
    ))

    assert res["statement_type"] == "SELECT"
    assert res["target_tables"] == ["orders"]
    assert len(res["sample_rows"]) == 5
    assert res["sample_rows"][0] == {"id": 0, "name": "row0"}


def test_preview_select_truncates_sample_at_10_rows():
    rows = [(i,) for i in range(50)]
    col_meta = [("id", "Int32")]
    c = _make_connector(execute_with_column_types_responses=[(rows, col_meta)])

    res = _run(c.preview_native_script(script="SELECT * FROM orders"))

    assert len(res["sample_rows"]) == 10
    assert any("truncated" in n for n in res["notes"])


# ---------------------------------------------------------------------
# preview_native_script — DML uses EXPLAIN SYNTAX
# ---------------------------------------------------------------------


def test_preview_update_runs_explain_syntax():
    """ClickHouse 24.x supports lightweight UPDATE — preview runs
    EXPLAIN SYNTAX only since ClickHouse has no transactional
    rollback."""
    explain_output = [("UPDATE orders SET status = 'archived' WHERE id < 100",)]
    c = _make_connector(execute_responses=[explain_output])

    res = _run(c.preview_native_script(
        script="UPDATE orders SET status='archived' WHERE id < 100",
    ))

    assert res["statement_type"] == "UPDATE"
    queries = c._client.queries
    assert len(queries) == 1
    assert queries[0].upper().startswith("EXPLAIN SYNTAX")
    assert res["rows_affected_estimate"] is None
    assert any(
        "transactional rollback" in n.lower()
        or "EXPLAIN" in n
        for n in res["notes"]
    )


# ---------------------------------------------------------------------
# preview_native_script — allowlist enforcement
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "script",
    [
        "DROP TABLE orders",
        "TRUNCATE TABLE orders",
        "GRANT SELECT ON orders TO bob",
        "SELECT 1; DROP TABLE orders;",
    ],
)
def test_preview_rejects_unsafe_scripts_before_db_call(script: str):
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.preview_native_script(script=script))

    assert c._client.queries == []


# ---------------------------------------------------------------------
# apply_native_script
# ---------------------------------------------------------------------


def test_apply_select_returns_rows_returned():
    rows = [(1,), (2,), (3,)]
    c = _make_connector(execute_responses=[rows])

    res = _run(c.apply_native_script(script="SELECT * FROM t"))

    assert res["success"] is True
    assert res["statement_type"] == "SELECT"
    assert res["rows_affected"] == 0
    assert res["rows_returned"] == 3


def test_apply_insert_returns_rows_affected_from_tuple_response():
    """Some clickhouse-driver versions return (inserted, total) for
    INSERT — surface the inserted count."""
    c = _make_connector(execute_responses=[(7, 7)])

    res = _run(c.apply_native_script(
        script="INSERT INTO archive (id) VALUES (1)",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "INSERT"
    assert res["rows_affected"] == 7


def test_apply_revalidates_allowlist_independently_of_preview():
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.apply_native_script(script="DROP TABLE orders"))


# ---------------------------------------------------------------------
# install_schema_validators
# ---------------------------------------------------------------------


def test_install_schema_validator_accepts_create_index():
    c = _make_connector()

    # Vanilla CREATE INDEX (sqlglot recognizes this; ClickHouse-
    # specific TYPE clauses fall back to "Command" and would need
    # their own validator if/when we extend the allowlist).
    res = _run(c.install_schema_validators(
        script="CREATE INDEX idx_orders_status ON orders(status)",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "CREATE INDEX"


@pytest.mark.parametrize(
    "script",
    [
        "CREATE TABLE x (id Int32) ENGINE = MergeTree()",
        "DROP TABLE orders",
        "SELECT 1",
        "UPDATE orders SET x=1 WHERE id=1",
    ],
)
def test_install_schema_validator_rejects_outside_allowlist(script: str):
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.install_schema_validators(script=script))

    assert c._client.queries == []
