"""Object catalog: Glue-backed categories, DDL via SHOW CREATE, name search."""

from __future__ import annotations

import pytest

from datalic_db_core import QueryResponse

from datalic_athena import AthenaConnector


class FakeGlue:
    def __init__(self, tables: list[dict] | None = None,
                 databases: list[str] | None = None):
        self.tables = tables or []
        self.databases = databases or []

    async def get_tables(self, **kwargs):
        return {"TableList": list(self.tables)}

    async def get_databases(self, **kwargs):
        return {"DatabaseList": [{"Name": n} for n in self.databases]}


def _connector(glue: FakeGlue) -> AthenaConnector:
    c = AthenaConnector({"database": "sales"})
    c._athena = object()
    c._glue = glue
    return c


def _glue_table(name: str, table_type: str = "EXTERNAL_TABLE",
                columns: list[str] | None = None) -> dict:
    return {
        "Name": name,
        "TableType": table_type,
        "StorageDescriptor": {
            "Columns": [{"Name": n, "Type": "string"} for n in (columns or [])],
            "Location": f"s3://bucket/{name}/",
        },
        "PartitionKeys": [],
    }


GLUE = FakeGlue(
    tables=[
        _glue_table("orders", columns=["id", "region"]),
        _glue_table("recent_orders", table_type="VIRTUAL_VIEW"),
        _glue_table("customers", columns=["id", "email"]),
    ],
    databases=["marketing", "sales"],
)


class TestCategories:
    @pytest.mark.asyncio
    async def test_declared_categories(self):
        cats = await _connector(GLUE).list_object_categories()
        assert [c.key for c in cats] == ["schemas", "tables", "views"]

    @pytest.mark.asyncio
    async def test_unknown_category_raises(self):
        with pytest.raises(ValueError, match="unknown object category"):
            await _connector(GLUE).list_objects("sequences")


class TestListObjects:
    @pytest.mark.asyncio
    async def test_schemas_are_glue_databases(self):
        objs = await _connector(GLUE).list_objects("schemas")
        assert [o.name for o in objs] == ["marketing", "sales"]
        assert all(o.category == "schemas" for o in objs)

    @pytest.mark.asyncio
    async def test_tables_exclude_views(self):
        objs = await _connector(GLUE).list_objects("tables")
        assert [o.name for o in objs] == ["customers", "orders"]
        assert objs[0].namespace == "sales"
        assert objs[0].meta["location"] == "s3://bucket/customers/"

    @pytest.mark.asyncio
    async def test_views_are_virtual_views_only(self):
        objs = await _connector(GLUE).list_objects("views")
        assert [o.name for o in objs] == ["recent_orders"]
        assert objs[0].native_type == "VIRTUAL_VIEW"


class TestObjectDDL:
    @pytest.mark.asyncio
    async def test_show_create_table_lines_joined(self):
        c = _connector(GLUE)
        seen: list[str] = []

        async def fake_execute(query, **kwargs):
            seen.append(query)
            return QueryResponse(
                columns=["createtab_stmt"],
                rows=[{"createtab_stmt": "CREATE EXTERNAL TABLE orders ("},
                      {"createtab_stmt": "  id bigint)"}],
                row_count=2,
            )

        c.execute = fake_execute
        ddl = await c.get_object_ddl("orders", "tables")
        assert seen == ["SHOW CREATE TABLE sales.orders"]
        assert ddl == "CREATE EXTERNAL TABLE orders (\n  id bigint)"

    @pytest.mark.asyncio
    async def test_views_use_show_create_view(self):
        c = _connector(GLUE)
        seen: list[str] = []

        async def fake_execute(query, **kwargs):
            seen.append(query)
            return QueryResponse(columns=["stmt"], rows=[{"stmt": "CREATE VIEW v AS SELECT 1"}])

        c.execute = fake_execute
        await c.get_object_ddl("recent_orders", "views")
        assert seen == ["SHOW CREATE VIEW sales.recent_orders"]

    @pytest.mark.asyncio
    async def test_no_ddl_category_raises(self):
        with pytest.raises(ValueError, match="no DDL for object category"):
            await _connector(GLUE).get_object_ddl("sales", "schemas")


class TestSearch:
    @pytest.mark.asyncio
    async def test_matches_tables_views_and_columns(self):
        hits = await _connector(GLUE).search_objects("order")
        names = [(o.category, o.name) for o in hits]
        assert ("tables", "orders") in names
        assert ("views", "recent_orders") in names

    @pytest.mark.asyncio
    async def test_column_hits_carry_their_table(self):
        hits = await _connector(GLUE).search_objects("email")
        assert [(o.category, o.name, o.meta["table"]) for o in hits] == [
            ("columns", "email", "customers"),
        ]

    @pytest.mark.asyncio
    async def test_exact_match_ranks_first(self):
        hits = await _connector(GLUE).search_objects("orders")
        assert hits[0].name == "orders"
        assert hits[0].meta["match"] == "exact"
