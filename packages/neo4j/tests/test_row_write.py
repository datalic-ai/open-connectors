"""Neo4j SupportsRowWrite — native Cypher build + parameterized apply.

Fake neo4j driver (no live DB): preview asserts the composed Cypher + bound
params per kind; apply asserts the statement runs with a $-named param DICT
(values bound, never interpolated) and the affected count comes from the result
summary counters.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_UPDATE,
    RowEdit,
    SupportsRowWrite,
)
from datalic_neo4j.connector import Neo4jConnector


class _Counters:
    def __init__(self, nodes_created=0, nodes_deleted=0, properties_set=0):
        self.nodes_created = nodes_created
        self.nodes_deleted = nodes_deleted
        self.properties_set = properties_set


class _Summary:
    def __init__(self, counters):
        self.counters = counters


class _Result:
    def __init__(self, counters):
        self._counters = counters

    async def consume(self):
        return _Summary(self._counters)


class _Session:
    def __init__(self, counters):
        self._counters = counters
        self.runs: list[tuple[str, dict]] = []

    async def run(self, cypher, params=None):
        self.runs.append((cypher, params))
        return _Result(self._counters)


class _Driver:
    def __init__(self, counters):
        self._session = _Session(counters)
        self.session_dbs: list[str | None] = []

    @asynccontextmanager
    async def session(self, database=None):
        self.session_dbs.append(database)
        yield self._session


def _connector(counters=None):
    c = Neo4jConnector.__new__(Neo4jConnector)
    c._database = "neo4j"
    c._driver = _Driver(counters or _Counters())
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_is_parameterized_with_set_then_pk_params():
    c = _connector()
    edit = RowEdit(table="Customer", kind=ROW_WRITE_UPDATE,
                   pk={"id": 5}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == (
        "MATCH (n:`Customer`) WHERE n.`id` = $pk_id "
        "SET n.`status` = $set_status, n.`qty` = $set_qty"
    )
    assert pv.params == ["shipped", 3, 5]  # SET values first, then PK
    assert pv.kind == ROW_WRITE_UPDATE
    assert pv._cypher_params == {"set_status": "shipped", "set_qty": 3, "pk_id": 5}


def test_insert_preview_uses_create():
    c = _connector()
    edit = RowEdit(table="Customer", kind=ROW_WRITE_INSERT,
                   values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "CREATE (n:`Customer`) SET n.`id` = $set_id, n.`status` = $set_status"
    assert pv.params == [9, "new"]
    assert pv._cypher_params == {"set_id": 9, "set_status": "new"}


def test_delete_preview_uses_detach_delete():
    c = _connector()
    edit = RowEdit(table="Customer", kind=ROW_WRITE_DELETE, pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "MATCH (n:`Customer`) WHERE n.`id` = $pk_id DETACH DELETE n"
    assert pv.params == [5]
    assert pv._cypher_params == {"pk_id": 5}


def test_update_without_pk_is_refused():
    c = _connector()
    edit = RowEdit(table="Customer", kind=ROW_WRITE_UPDATE, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="Customer", kind=ROW_WRITE_DELETE)))


def test_insert_without_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="at least one column value"):
        asyncio.run(c.preview_row_edit(RowEdit(table="Customer", kind=ROW_WRITE_INSERT)))


def test_update_without_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="at least one column value"):
        asyncio.run(c.preview_row_edit(
            RowEdit(table="Customer", kind=ROW_WRITE_UPDATE, pk={"id": 1})))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="Customer", kind="bogus")))


def test_apply_binds_param_dict_and_returns_counter_count_for_update():
    c = _connector(_Counters(properties_set=2))
    edit = RowEdit(table="Customer", kind=ROW_WRITE_UPDATE,
                   pk={"id": 5}, values={"status": "shipped"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 2
    cypher, params = c._driver._session.runs[0]
    assert cypher.startswith("MATCH (n:`Customer`)")
    # A param DICT is bound — values are not interpolated into the Cypher text.
    assert params == {"set_status": "shipped", "pk_id": 5}
    assert "shipped" not in cypher and "5" not in cypher


def test_apply_returns_nodes_created_for_insert():
    c = _connector(_Counters(nodes_created=1))
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="Customer", kind=ROW_WRITE_INSERT, values={"id": 1})))
    assert n == 1


def test_apply_returns_nodes_deleted_for_delete():
    c = _connector(_Counters(nodes_deleted=1))
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="Customer", kind=ROW_WRITE_DELETE, pk={"id": 5})))
    assert n == 1


def test_update_with_unchanged_value_still_reports_one():
    """An UPDATE that matches a row but sets the same value reports 0 in
    properties_set; the mixin reports 1 so the grid reflects the touched row."""
    c = _connector(_Counters(properties_set=0))
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="Customer", kind=ROW_WRITE_UPDATE,
                pk={"id": 5}, values={"status": "same"})))
    assert n == 1


def test_schema_none_targets_connected_database_through_preview_and_apply():
    """edit.schema is an optional Neo4j database override; when None the apply
    path targets the connected self._database (Neo4j has no SQL schema, so a
    None namespace must not raise AttributeError reading a missing _schema)."""
    c = _connector(_Counters(nodes_deleted=1))
    edit = RowEdit(table="Customer", kind=ROW_WRITE_DELETE, schema=None, pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "MATCH (n:`Customer`) WHERE n.`id` = $pk_id DETACH DELETE n"
    n = asyncio.run(c.apply_row_edit(edit))
    assert n == 1
    assert c._driver.session_dbs[-1] == "neo4j"


def test_schema_override_targets_named_database():
    c = _connector(_Counters(nodes_deleted=1))
    edit = RowEdit(table="Customer", kind=ROW_WRITE_DELETE, schema="analytics", pk={"id": 5})
    asyncio.run(c.apply_row_edit(edit))
    assert c._driver.session_dbs[-1] == "analytics"
