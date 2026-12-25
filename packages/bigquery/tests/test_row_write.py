"""BigQuery SupportsRowWrite — parameterized DML build + apply.

Fake bigquery.Client (no live DB): preview asserts the composed Standard-SQL
+ bound params per kind (backtick-wrapped qualified path, ``@name`` named
placeholders, params holding the bound VALUES in placeholder order — never
interpolated); apply asserts the DML job ran and returns the job's
``num_dml_affected_rows``. UPDATE/DELETE with no PK is refused; an unknown
kind raises; ``schema=None`` falls back to ``self._dataset`` through preview
AND apply.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_UPDATE,
    RowEdit,
    SupportsRowWrite,
)
from datalic_bigquery.connector import BigQueryConnector


class _FakeJob:
    def __init__(self, affected: int) -> None:
        self.num_dml_affected_rows = affected

    def result(self):
        return []


class _FakeClient:
    def __init__(self, affected: int = 1) -> None:
        self._affected = affected
        self.calls: list = []  # (sql, job_config)

    def query(self, sql, job_config=None):
        self.calls.append((sql, job_config))
        return _FakeJob(self._affected)


def _connector(affected: int = 1, project: str = "proj", dataset: str = "ds"):
    c = BigQueryConnector.__new__(BigQueryConnector)
    c._project = project
    c._dataset = dataset
    c._client = _FakeClient(affected)
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsRowWrite)


def test_update_preview_is_parameterized_with_set_then_pk_params():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, schema="sales",
                   pk={"id": 5}, values={"status": "shipped", "qty": 3})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == (
        "UPDATE `proj.sales.orders` SET `status` = @v0, `qty` = @v1 WHERE `id` = @p0"
    )
    assert pv.params == ["shipped", 3, 5]  # SET values first, then PK
    assert pv.kind == ROW_WRITE_UPDATE


def test_insert_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9, "status": "new"})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "INSERT INTO `proj.ds.orders` (`id`, `status`) VALUES (@v0, @v1)"
    assert pv.params == [9, "new"]


def test_delete_preview():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, schema="sales", pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "DELETE FROM `proj.sales.orders` WHERE `id` = @p0"
    assert pv.params == [5]


def test_qualified_path_omits_project_when_unknown():
    c = _connector(project="")
    edit = RowEdit(table="orders", kind=ROW_WRITE_DELETE, schema="sales", pk={"id": 5})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "DELETE FROM `sales.orders` WHERE `id` = @p0"


def test_preview_schema_none_falls_back_to_connected_dataset():
    c = _connector(dataset="warehouse")
    edit = RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 1})
    pv = asyncio.run(c.preview_row_edit(edit))
    assert pv.sql == "INSERT INTO `proj.warehouse.orders` (`id`) VALUES (@v0)"


def test_update_without_pk_is_refused():
    c = _connector()
    edit = RowEdit(table="orders", kind=ROW_WRITE_UPDATE, values={"status": "x"})
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(edit))


def test_delete_without_pk_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="requires a primary key"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_DELETE)))


def test_insert_without_values_is_refused():
    c = _connector()
    with pytest.raises(ValueError, match="insert requires at least one column value"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind=ROW_WRITE_INSERT)))


def test_unknown_kind_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown row-write kind: bogus"):
        asyncio.run(c.preview_row_edit(RowEdit(table="orders", kind="bogus")))


def test_apply_runs_dml_and_returns_num_dml_affected_rows():
    c = _connector(affected=2)
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_DELETE, schema="sales", pk={"id": 5})))
    assert n == 2
    sql, job_config = c._client.calls[0]
    assert sql.startswith("DELETE FROM `proj.sales.orders`")
    # Values are bound as named query parameters, never interpolated.
    assert job_config is not None
    names = {p.name for p in job_config.query_parameters}
    assert names == {"p0"}
    assert "5" not in sql


def test_apply_schema_none_falls_back_and_returns_count():
    c = _connector(affected=1, dataset="warehouse")
    n = asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 7, "status": "new"})))
    assert n == 1
    sql, job_config = c._client.calls[0]
    assert sql.startswith("INSERT INTO `proj.warehouse.orders`")
    names = {p.name for p in job_config.query_parameters}
    assert names == {"v0", "v1"}


def test_apply_insert_param_values_match_bound_order():
    c = _connector(affected=1)
    asyncio.run(c.apply_row_edit(
        RowEdit(table="orders", kind=ROW_WRITE_INSERT, values={"id": 9, "status": "new"})))
    _sql, job_config = c._client.calls[0]
    by_name = {p.name: p.value for p in job_config.query_parameters}
    assert by_name == {"v0": 9, "v1": "new"}
