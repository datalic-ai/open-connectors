"""ClickHouse SupportsRowWrite — parameterized mutation build + apply.

Fake clickhouse-driver client (no live DB): preview asserts the composed
statement + bound params per kind; apply asserts the statement runs and the
return is an int. ClickHouse UPDATE/DELETE compile to async ALTER … mutations and
INSERT binds values as a list of row tuples, so the shapes differ from the
SQL-OLTP reference impls.
"""

import asyncio

import pytest

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_UPDATE,
    RowEdit,
    SupportsRowWrite,
)
from datalic_clickhouse.connector import ClickHouseConnector


class _Client:
    """Records (sql, params) and returns a fixed value from execute()."""

    def __init__(self, result=1):
        self.result = result
        self.executed = []

    def execute(self, sql, params=None, **kwargs):
        self.executed.append((sql, params))
        return self.result


def _connector(result=1, database="default"):
    c = ClickHouseConnector.__new__(ClickHouseConnector)
    c._database = database
    c._client = _Client(result)
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_is_async_alter_mutation_with_bound_params():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="sales",
                   pk={"id": 5}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == (
        "ALTER TABLE `sales`.`orders` "
        "UPDATE `status` = %(v0)s, `qty` = %(v1)s WHERE `id` = %(p0)s"
    )
    # values bound, never interpolated; SET values first, then PK.
    assert pv.params == ["shipped", 3, 5]
    assert "shipped" not in pv.sql and "5" not in pv.sql
    assert pv.kind == ROW_WRITE_UPDATE


def test_delete_preview_is_async_alter_delete_mutation():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, schema="sales", pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "ALTER TABLE `sales`.`orders` DELETE WHERE `id` = %(p0)s"
    assert pv.params == [5]
    assert "5" not in pv.sql


def test_insert_preview_emits_values_clause_with_row_params():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, schema="sales",
                   values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    # clickhouse-driver carries the row values as the params arg, not in the SQL.
    assert pv.sql == "INSERT INTO `sales`.`orders` (`id`, `status`) VALUES"
    assert pv.params == [9, "new"]


def test_update_without_pk_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE)))


def test_update_without_values_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"id": 5})
    with pytest.raises(ValueError, match="at least one column value"):
        asyncio.run(c.preview_row_edit(edit))


def test_insert_without_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="at least one column value"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_INSERT)))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind="bogus")))


def test_apply_update_runs_alter_and_returns_int():
    c = _connector(result=1)
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="sales",
                   pk={"id": 5}, values={"status": "shipped"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert isinstance(n, int)
    sql, params = c._client.executed[0]
    assert sql.startswith("ALTER TABLE `sales`.`orders` UPDATE")
    # named-param dict the driver consumes for the mutation.
    assert params == {"v0": "shipped", "p0": 5}


def test_apply_delete_runs_alter_delete():
    c = _connector(result=2)
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, schema="sales", pk={"id": 5})
    n = asyncio.run(c.apply_row_edit(edit))
    assert isinstance(n, int)
    sql, params = c._client.executed[0]
    assert sql.startswith("ALTER TABLE `sales`.`orders` DELETE WHERE")
    assert params == {"p0": 5}


def test_apply_insert_binds_row_as_list_of_tuples():
    c = _connector(result=1)
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, schema="sales",
                   values={"id": 9, "status": "new"})
    n = asyncio.run(c.apply_row_edit(edit))
    assert isinstance(n, int)
    sql, params = c._client.executed[0]
    assert sql == "INSERT INTO `sales`.`orders` (`id`, `status`) VALUES"
    # clickhouse-driver wants a list of row tuples for INSERT, not named params.
    assert params == [(9, "new")]


def test_apply_coerces_unreportable_mutation_count_to_int():
    """ClickHouse mutations are async and don't report a count; None coerces to 0."""
    c = _connector(result=None)
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, pk={"id": 5})
    assert asyncio.run(c.apply_row_edit(edit)) == 0


def test_schema_none_falls_back_to_connected_database_in_preview_and_apply():
    c = _connector(database="analytics")
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, pk={"id": 5},
                   values={"status": "x"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql.startswith("ALTER TABLE `analytics`.`orders` UPDATE")
    asyncio.run(c.apply_row_edit(edit))
    assert c._client.executed[0][0].startswith("ALTER TABLE `analytics`.`orders` UPDATE")
