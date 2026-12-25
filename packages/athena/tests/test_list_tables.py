"""list_tables / describe_table read Glue, with a logged information_schema
fallback when Glue is not reachable."""

from __future__ import annotations

from typing import Any

import pytest

from datalic_db_core import QueryResponse

from datalic_athena import AthenaConnector


class FakeGlue:
    def __init__(self, table_pages: list[dict] | None = None,
                 database_pages: list[dict] | None = None,
                 table: dict | None = None):
        self.table_pages = list(table_pages or [])
        self.database_pages = list(database_pages or [])
        self.table = table
        self.calls: list[tuple[str, dict]] = []

    async def get_tables(self, **kwargs):
        self.calls.append(("get_tables", kwargs))
        return self.table_pages.pop(0)

    async def get_databases(self, **kwargs):
        self.calls.append(("get_databases", kwargs))
        return self.database_pages.pop(0)

    async def get_table(self, **kwargs):
        self.calls.append(("get_table", kwargs))
        if self.table is None:
            raise RuntimeError("no table configured")
        return {"Table": self.table}


class BrokenGlue:
    """Glue client whose every call fails — simulates missing permissions."""

    async def get_tables(self, **kwargs):
        raise PermissionError("AccessDeniedException: glue:GetTables")

    async def get_table(self, **kwargs):
        raise PermissionError("AccessDeniedException: glue:GetTable")


def _connector(glue: Any) -> AthenaConnector:
    c = AthenaConnector({"database": "sales"})
    c._athena = object()  # connect() early-returns
    c._glue = glue
    return c


def _glue_table(name: str, columns: list[tuple[str, str]] | None = None,
                partition_keys: list[tuple[str, str]] | None = None,
                table_type: str = "EXTERNAL_TABLE") -> dict:
    return {
        "Name": name,
        "TableType": table_type,
        "StorageDescriptor": {
            "Columns": [{"Name": n, "Type": t} for n, t in (columns or [])],
        },
        "PartitionKeys": [{"Name": n, "Type": t} for n, t in (partition_keys or [])],
    }


class TestListTables:
    @pytest.mark.asyncio
    async def test_contract_shape_and_quoting(self):
        glue = FakeGlue(table_pages=[
            {"TableList": [_glue_table("orders"), _glue_table("customers")]},
        ])
        result = await _connector(glue).list_tables()
        assert result == [
            {"name": "customers", "schema": "sales",
             "fully_qualified": '"sales"."customers"'},
            {"name": "orders", "schema": "sales",
             "fully_qualified": '"sales"."orders"'},
        ]

    @pytest.mark.asyncio
    async def test_paginates_glue(self):
        glue = FakeGlue(table_pages=[
            {"TableList": [_glue_table("zebra")], "NextToken": "t1"},
            {"TableList": [_glue_table("alpha")]},
        ])
        result = await _connector(glue).list_tables()
        assert [r["name"] for r in result] == ["alpha", "zebra"]
        assert glue.calls[1][1].get("NextToken") == "t1"

    @pytest.mark.asyncio
    async def test_glue_failure_falls_back_to_information_schema(self):
        """Credentials without Glue permissions still get a table list —
        via a (billed) information_schema query, with the fallback logged."""
        c = _connector(BrokenGlue())
        seen: list[str] = []

        async def fake_execute(query, **kwargs):
            seen.append(query)
            return QueryResponse(
                columns=["table_name"],
                rows=[{"table_name": "orders"}],
                row_count=1,
            )

        c.execute = fake_execute
        result = await c.list_tables()
        assert result == [{
            "name": "orders", "schema": "sales",
            "fully_qualified": '"sales"."orders"',
        }]
        assert "information_schema.tables" in seen[0]
        assert "table_schema = 'sales'" in seen[0]


class TestDescribeTable:
    @pytest.mark.asyncio
    async def test_columns_and_partition_keys_from_glue(self):
        glue = FakeGlue(table=_glue_table(
            "orders",
            columns=[("id", "bigint"), ("total", "double")],
            partition_keys=[("dt", "string")],
        ))
        schema = await _connector(glue).describe_table("orders")
        assert schema.database_type == "athena"
        assert [c.name for c in schema.columns] == ["id", "total", "dt"]
        assert schema.columns[0].data_type == "integer"
        assert schema.columns[1].data_type == "float"
        # Partition keys are queryable columns, flagged in native_type.
        assert schema.columns[2].native_type == "string (partition key)"
        # No row count: counting would scan (and bill for) the S3 data.
        assert schema.row_count is None

    @pytest.mark.asyncio
    async def test_view_table_type(self):
        glue = FakeGlue(table=_glue_table(
            "recent_orders", columns=[("id", "bigint")],
            table_type="VIRTUAL_VIEW",
        ))
        schema = await _connector(glue).describe_table("recent_orders")
        assert schema.table_type == "VIEW"

    @pytest.mark.asyncio
    async def test_glue_failure_falls_back_to_information_schema(self):
        c = _connector(BrokenGlue())
        seen: list[str] = []

        async def fake_execute(query, **kwargs):
            seen.append(query)
            return QueryResponse(
                columns=["column_name", "data_type"],
                rows=[{"column_name": "id", "data_type": "bigint"}],
                row_count=1,
            )

        c.execute = fake_execute
        schema = await c.describe_table("orders")
        assert [c_.name for c_ in schema.columns] == ["id"]
        assert schema.columns[0].data_type == "integer"
        assert "information_schema.columns" in seen[0]
