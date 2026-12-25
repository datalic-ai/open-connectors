"""Unit tests for the Cosmos DB connector against a scripted fake client."""

from __future__ import annotations

import inspect
import re

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import (
    ANALYZE_COLUMN_PARAMS,
    DatabaseConnector,
    SupportsAnalyzeColumn,
    SupportsRowCount,
    SupportsRowRead,
    SupportsSample,
    SupportsTableStats,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_cosmosdb import CAPABILITIES, CosmosDBConnector
from tests.fake_cosmos import FakeCosmosClient

ITEMS = [
    {"id": f"i{i}", "kind": "a" if i % 3 else "b", "amount": float(i), "meta": {"src": "s"},
     "_rid": "x", "_etag": "y", "_ts": 1700000000 + i}
    for i in range(1, 6)
]


def default_responder(query: str, params: list, kwargs: dict) -> list:
    if query.startswith("SELECT VALUE COUNT(1) FROM (SELECT DISTINCT"):
        return [2]
    if query.startswith("SELECT VALUE COUNT(1)"):
        if "IS_NUMBER" in query:
            return [4]
        return [4] if "IS_DEFINED" in query else [5]
    if query.startswith("SELECT TOP 1 VALUE"):
        return [1.0] if "amount" in query else ["a"]
    if query.startswith("SELECT VALUE MIN"):
        return [1.0]
    if query.startswith("SELECT VALUE MAX"):
        return [5.0]
    if query.startswith("SELECT VALUE AVG") and "*" in query:
        return [11.0]
    if query.startswith("SELECT VALUE AVG"):
        return [3.0]
    if "GROUP BY" in query:
        return [{"v": "b", "n": 1}, {"v": "a", "n": 4}]
    return list(ITEMS)


@pytest.fixture
def fake() -> FakeCosmosClient:
    return FakeCosmosClient(default_responder)


@pytest.fixture
def conn(fake) -> CosmosDBConnector:
    return CosmosDBConnector({"database": "db"}, client=fake)


def sent(fake: FakeCosmosClient) -> str:
    return fake.queries[-1][1]


class TestProtocol:
    def test_protocols(self, conn):
        for proto in (
            DatabaseConnector, SupportsSample, SupportsRowRead, SupportsRowCount,
            SupportsAnalyzeColumn, SupportsTableStats,
        ):
            assert isinstance(conn, proto), proto.__name__

    def test_analyze_column_params(self):
        params = inspect.signature(CosmosDBConnector.analyze_column).parameters
        assert all(p in params for p in ANALYZE_COLUMN_PARAMS)

    def test_capabilities(self):
        assert CAPABILITIES.write is False

    def test_identity(self, conn):
        assert conn.database_type == "cosmosdb"


class TestConnection:
    async def test_connect(self, conn):
        assert await conn.test_connection() is True

    async def test_connect_failure(self, fake, conn):
        fake.fail_read = True
        assert await conn.test_connection() is False

    async def test_disconnect(self, fake, conn):
        await conn.disconnect()
        assert fake.closed

    def test_config_requires_endpoint_and_key(self):
        with pytest.raises(ValueError, match="endpoint"):
            CosmosDBConnector({"database": "db"})._build_client()


class TestSchema:
    async def test_list_tables(self, conn):
        tables = await conn.list_tables()
        assert tables == [{"name": "items", "schema": "db", "fully_qualified": "db.items"}]

    async def test_describe_table(self, conn, fake):
        schema = await conn.describe_table("items")
        names = [c.name for c in schema.columns]
        assert names[:2] == ["id", "kind"]
        assert schema.columns[0].primary_key and schema.columns[1].primary_key
        cols = {c.name: c for c in schema.columns}
        assert "_rid" not in cols and "_ts" in cols
        assert cols["amount"].data_type == "float"
        assert cols["meta.src"].native_type == "string"
        assert any(q[1].startswith("SELECT TOP 100 * FROM c") for q in fake.queries)

    async def test_qualified_name(self, conn, fake):
        await conn.count_rows("db.items")
        assert fake.queries[-1][0] == "items"


class TestExecute:
    async def test_payload_object(self, conn, fake):
        res = await conn.execute({
            "container": "items", "query": "SELECT * FROM c WHERE c.kind = @k",
            "parameters": [{"name": "@k", "value": "a"}],
        })
        assert res.row_count == 5
        assert "_rid" not in res.rows[0] and "_ts" in res.rows[0]
        assert fake.queries[-1][2] == [{"name": "@k", "value": "a"}]
        assert res.query_type == "cosmos_sql"

    async def test_string_uses_config_container(self, fake):
        c = CosmosDBConnector({"database": "db", "container": "items"}, client=fake)
        res = await c.execute("SELECT * FROM c")
        assert res.row_count == 5

    async def test_string_without_container_raises(self, conn):
        with pytest.raises(ValueError, match="needs a container"):
            await conn.execute("SELECT * FROM c")

    async def test_json_string_payload(self, conn):
        res = await conn.execute('{"container": "items", "query": "SELECT * FROM c"}')
        assert res.row_count == 5

    async def test_max_rows_truncates(self, conn):
        res = await conn.execute({"container": "items", "query": "SELECT * FROM c"}, max_rows=2)
        assert res.row_count == 2 and res.truncated

    async def test_value_scalars(self, fake):
        fake.responder = lambda q, p, k: [7]
        c = CosmosDBConnector({"database": "db"}, client=fake)
        res = await c.execute({"container": "items", "query": "SELECT VALUE COUNT(1) FROM c"})
        assert res.rows == [{"value": 7}]

    async def test_grid_sort_appended_with_alias(self, conn, fake):
        await conn.execute(
            {"container": "items", "query": "SELECT * FROM root r WHERE r.a > 1"},
            order_by="meta.src", order_dir="desc",
        )
        assert sent(fake) == 'SELECT * FROM root r WHERE r.a > 1 ORDER BY r["meta"]["src"] DESC'

    async def test_grid_sort_refused_on_ordered_query(self, conn):
        with pytest.raises(ValueError, match="put the ORDER BY in the query"):
            await conn.execute(
                {"container": "items", "query": "SELECT * FROM c ORDER BY c.a"}, order_by="b",
            )

    async def test_offset_server_side(self, conn, fake):
        await conn.execute({"container": "items", "query": "SELECT * FROM c"}, offset=10, max_rows=5)
        assert sent(fake) == "SELECT * FROM c OFFSET 10 LIMIT 6"

    async def test_offset_client_side_with_top(self, conn, fake):
        res = await conn.execute(
            {"container": "items", "query": "SELECT TOP 5 * FROM c"}, offset=3, max_rows=5,
        )
        assert sent(fake) == "SELECT TOP 5 * FROM c"
        assert [r["id"] for r in res.rows] == ["i4", "i5"]

    async def test_sort_field_injection_is_quoted(self, conn, fake):
        await conn.execute(
            {"container": "items", "query": "SELECT * FROM c"}, order_by='x"] DESC; DROP c --',
        )
        assert sent(fake).endswith('ORDER BY c["x\\"] DESC; DROP c --"] ASC')

    async def test_unknown_direction(self, conn):
        with pytest.raises(ValueError, match="unknown sort direction"):
            await conn.execute({"container": "items", "query": "SELECT * FROM c"}, order_dir="up")

    @pytest.mark.parametrize("payload", [
        {"container": "items", "query": "DELETE FROM c"},
        {"container": "items", "query": "SELECT udf.f(c) FROM c"},
        {"container": "items", "query": "SELECT * FROM c", "sproc": "x"},
        {"container": "items"},
        "UPDATE c SET a = 1",
        ["SELECT * FROM c"],
    ])
    async def test_refused_before_network(self, conn, fake, payload):
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute(payload)
        assert fake.queries == []

    async def test_bad_parameters(self, conn):
        with pytest.raises(ValueError, match="parameter"):
            await conn.execute({"container": "items", "query": "SELECT * FROM c",
                                "parameters": [{"name": "k", "value": 1}]})

    async def test_bad_container_name(self, conn):
        with pytest.raises(ValueError, match="invalid container"):
            await conn.execute({"container": "a/b", "query": "SELECT * FROM c"})


class TestBrowse:
    async def test_read_rows(self, conn, fake):
        await conn.read_rows("items", limit=10, offset=20, order_by="amount", order_dir="desc")
        assert sent(fake) == 'SELECT * FROM c ORDER BY c["amount"] DESC OFFSET 20 LIMIT 10'

    async def test_read_rows_default_id(self, conn, fake):
        await conn.sample("items", 3)
        assert sent(fake) == 'SELECT * FROM c ORDER BY c["id"] ASC OFFSET 0 LIMIT 3'

    async def test_count_rows(self, conn, fake):
        assert await conn.count_rows("items") == 5
        assert sent(fake) == "SELECT VALUE COUNT(1) FROM c"


class TestAnalyzeColumn:
    async def test_numeric_envelope(self, conn, fake):
        env = await conn.analyze_column("items", "amount", where_clause="c.kind = 'a'")
        assert env["row_count"] == 5 and env["non_null_count"] == 4 and env["null_count"] == 1
        assert env["min"] == 1.0 and env["max"] == 5.0 and env["mean"] == 3.0
        # population variance 11 - 9 = 2, sample correction 4/3
        assert env["stddev"] == pytest.approx((2 * 4 / 3) ** 0.5)
        assert env["top_values"][0] == {"value": "a", "count": 4}
        assert env["distinct_count"] == 2
        assert env["inferred_type"] == "numeric" and env["schema_type"] == "double"
        texts = [q[1] for q in fake.queries]
        assert all("(c.kind = 'a')" in t for t in texts)
        assert any(re.search(r"GROUP BY c\[\"amount\"\]$", t) for t in texts)

    async def test_group_by_failure_falls_back_to_scan(self, fake):
        def responder(q, p, k):
            if "GROUP BY" in q or "DISTINCT" in q:
                raise RuntimeError("cross partition GROUP BY not supported")
            if q.startswith("SELECT VALUE c["):
                return ["a", "a", "b"]
            return default_responder(q, p, k)

        fake.responder = responder
        env = await CosmosDBConnector({"database": "db"}, client=fake).analyze_column("items", "kind")
        assert env["top_values"] == [{"value": "a", "count": 2}, {"value": "b", "count": 1}]
        assert env["distinct_count"] == 2

    async def test_where_clause_guarded(self, conn, fake):
        with pytest.raises(ReadOnlyQueryError):
            await conn.analyze_column("items", "amount", where_clause="1=1) ; DELETE FROM c --")
        assert fake.queries == []

    @pytest.mark.parametrize("top_n", [0, 101, True])
    async def test_top_n_bounds(self, conn, top_n):
        with pytest.raises(ValueError):
            await conn.analyze_column("items", "amount", top_n=top_n)

    async def test_zero_distinct(self, fake):
        fake.responder = lambda q, p, k: [0] if "COUNT" in q else []
        env = await CosmosDBConnector({"database": "db"}, client=fake).analyze_column("items", "x")
        assert env["top_values"] is None
        assert env["top_values_skipped_reason"] == "field has zero distinct values"

    async def test_high_cardinality(self, fake):
        def responder(q, p, k):
            if "DISTINCT" in q:
                return [500]
            return default_responder(q, p, k)

        fake.responder = responder
        env = await CosmosDBConnector({"database": "db"}, client=fake).analyze_column(
            "items", "kind", top_n=5)
        assert "high cardinality" in env["top_values_skipped_reason"]


class TestMetadata:
    async def test_version_and_stats(self, conn):
        assert "gateway 2.0.0" in await conn.get_version()
        stats = await conn.get_database_stats()
        assert stats.table_count == 1
        ts = await conn.get_table_stats("items")
        assert ts.row_count == 5 and ts.total_size_bytes == 12 * 1024

    async def test_introspect(self, conn):
        scope = await conn.introspect_scope()
        assert scope["objects"][0]["object_type"] == "container"

    def test_enforce_read_only(self, conn):
        conn.enforce_read_only({"container": "items", "query": "SELECT * FROM c"})
        with pytest.raises(ReadOnlyViolationError):
            conn.enforce_read_only("DELETE FROM c")

    def test_classify(self, conn):
        roles = conn.classify_result_columns(
            [{"name": "k", "type": "string"}, {"name": "n", "type": "integer"}], [["a", 1]])
        assert len(roles) == 2
