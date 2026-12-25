"""QuestDB connector against a fake /exec endpoint (httpx.MockTransport)."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core import (
    ANALYZE_COLUMN_PARAMS,
    DatabaseConnector,
    SupportsAnalyzeColumn,
    SupportsQueryCount,
    SupportsRowCount,
    SupportsRowRead,
    SupportsSample,
    SupportsTableStats,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_questdb import CAPABILITIES, QuestDBConnector
from datalic_questdb.connector import (
    QuestDBError,
    normalize_questdb_type,
    quote_ident,
    quote_literal,
)


def _doc(columns: list[tuple[str, str]], dataset: list[list[Any]]) -> dict[str, Any]:
    return {
        "query": "",
        "columns": [{"name": n, "type": t} for n, t in columns],
        "timestamp": -1,
        "dataset": dataset,
        "count": len(dataset),
    }


class FakeQuestDB:
    """Answers /exec by the first matching substring rule; records every call."""

    def __init__(self, rules: list[tuple[str, Any]]) -> None:
        self.rules = rules
        self.calls: list[dict[str, str]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        self.calls.append(params)
        q = params.get("query", "")
        for needle, answer in self.rules:
            if needle in q:
                body = answer(params) if callable(answer) else answer
                status = 400 if "error" in body else 200
                return httpx.Response(status, json=body)
        return httpx.Response(400, json={"query": q, "error": f"no fake rule for {q}", "position": 0})


def _conn(rules: list[tuple[str, Any]]) -> tuple[QuestDBConnector, FakeQuestDB]:
    fake = FakeQuestDB(rules)
    return QuestDBConnector({"host": "fake"}, transport=httpx.MockTransport(fake)), fake


ONE = ("SELECT 1", _doc([("1", "INT")], [[1]]))
TABLES = ("tables()", _doc(
    [("id", "INT"), ("table_name", "STRING"), ("designatedTimestamp", "STRING"),
     ("walEnabled", "BOOLEAN"), ("matView", "BOOLEAN")],
    [[1, "trades", "ts", True, False], [2, "sys.telemetry_wal", None, False, False],
     [3, "quotes", "ts", False, False]],
))
COLUMNS = ("table_columns", _doc(
    [("column", "STRING"), ("type", "STRING"), ("designated", "BOOLEAN")],
    [["ts", "TIMESTAMP", True], ["sym", "SYMBOL", False], ["price", "DOUBLE", False],
     ["ok", "BOOLEAN", False]],
))


class TestProtocol:
    def test_protocols(self):
        c = QuestDBConnector({})
        for proto in (DatabaseConnector, SupportsSample, SupportsRowRead, SupportsRowCount,
                      SupportsQueryCount, SupportsTableStats, SupportsAnalyzeColumn):
            assert isinstance(c, proto)

    def test_analyze_column_signature(self):
        import inspect
        params = inspect.signature(QuestDBConnector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities(self):
        assert CAPABILITIES.write is False
        assert CAPABILITIES.paging is True
        assert CAPABILITIES.table_stats is True

    def test_identity(self):
        assert QuestDBConnector.database_type == "questdb"
        assert QuestDBConnector.OBJECT_REF_LEVELS == 2


class TestHelpers:
    @pytest.mark.parametrize("native,expected", [
        ("SYMBOL", "string"), ("LONG", "integer"), ("DOUBLE", "float"),
        ("TIMESTAMP", "datetime"), ("BOOLEAN", "boolean"), ("GEOHASH(8c)", "string"),
        ("DOUBLE[]", "array"), ("UUID", "uuid"), ("VARCHAR", "string"), ("", "unknown"),
    ])
    def test_type_map(self, native, expected):
        assert normalize_questdb_type(native) == expected

    def test_quote_ident(self):
        assert quote_ident("my table") == '"my table"'
        for bad in ('a"b', "", "a\nb"):
            with pytest.raises(ValueError):
                quote_ident(bad)

    def test_quote_literal(self):
        assert quote_literal("o'k") == "'o''k'"


class TestQueries:
    async def test_connect_and_test(self):
        c, _ = _conn([ONE])
        assert await c.test_connection() is True
        await c.disconnect()

    async def test_test_connection_false_on_error(self):
        c, _ = _conn([])
        assert await c.test_connection() is False

    async def test_list_tables_skips_system(self):
        c, _ = _conn([ONE, TABLES])
        tables = await c.list_tables()
        assert [t["name"] for t in tables] == ["quotes", "trades"]
        assert tables[1]["fully_qualified"] == '"trades"'

    async def test_describe_table(self):
        c, fake = _conn([ONE, COLUMNS, ("count()", _doc([("n", "LONG")], [[42]]))])
        schema = await c.describe_table("trades")
        assert [col.name for col in schema.columns] == ["ts", "sym", "price", "ok"]
        assert schema.columns[0].data_type == "datetime"
        assert schema.columns[0].nullable is False
        assert schema.row_count == 42
        assert any("table_columns('trades')" in call["query"] for call in fake.calls)

    async def test_execute_pages_with_limit_window(self):
        rows = [[i, "A"] for i in range(4)]
        c, fake = _conn([ONE, ("FROM trades", _doc([("i", "LONG"), ("sym", "SYMBOL")], rows))])
        resp = await c.execute("SELECT i, sym FROM trades", max_rows=3, offset=5)
        assert resp.row_count == 3
        assert resp.truncated is True
        assert resp.columns == ["i", "sym"]
        assert resp.query_type == "sql"
        assert fake.calls[-1]["limit"] == "6,9"

    async def test_execute_order_by_wraps(self):
        c, fake = _conn([ONE, ("ORDER BY", _doc([("i", "LONG")], [[1]]))])
        await c.execute("SELECT i FROM trades SAMPLE BY 1h", order_by="i", order_dir="desc")
        assert fake.calls[-1]["query"] == (
            'SELECT * FROM (SELECT i FROM trades SAMPLE BY 1h) ORDER BY "i" DESC'
        )

    async def test_execute_bad_direction(self):
        c, _ = _conn([ONE])
        with pytest.raises(ValueError):
            await c.execute("SELECT 1", order_dir="sideways")

    async def test_execute_refuses_write_before_network(self):
        c, fake = _conn([ONE])
        with pytest.raises(ReadOnlyQueryError):
            await c.execute("DROP TABLE trades")
        assert all("DROP" not in call.get("query", "") for call in fake.calls)

    async def test_execute_non_string(self):
        c, _ = _conn([ONE])
        with pytest.raises(ValueError):
            await c.execute({"query": "SELECT 1"})

    async def test_server_error_surfaces(self):
        c, _ = _conn([ONE, ("nosuch", {"query": "x", "error": "table does not exist", "position": 14})])
        with pytest.raises(QuestDBError, match="table does not exist"):
            await c.execute("SELECT * FROM nosuch")

    async def test_count_query(self):
        c, fake = _conn([ONE, ("count() AS n FROM (", _doc([("n", "LONG")], [[7]]))])
        assert await c.count_query("SELECT * FROM trades LATEST ON ts PARTITION BY sym") == 7

    async def test_count_query_rejects_show(self):
        c, _ = _conn([ONE])
        with pytest.raises(ValueError):
            await c.count_query("SHOW TABLES")

    async def test_sample_uses_negative_limit(self):
        c, fake = _conn([ONE, ("LIMIT -3", _doc([("i", "LONG")], [[1], [2], [3]]))])
        resp = await c.sample("trades", limit=3)
        assert resp.row_count == 3

    async def test_read_rows(self):
        c, fake = _conn([ONE, ('FROM "trades"', _doc([("i", "LONG")], [[1], [2]]))])
        resp = await c.read_rows("trades", limit=2, offset=10, order_by="i")
        assert resp.row_count == 2
        assert fake.calls[-1]["limit"] == "11,12"
        assert 'ORDER BY "i" ASC' in fake.calls[-1]["query"]

    async def test_explain(self):
        c, fake = _conn([ONE, ("EXPLAIN", _doc([("QUERY PLAN", "STRING")], [["Sort"], ["  DataFrame"]]))])
        plan = await c.explain("SELECT * FROM trades")
        assert plan.plan_text == "Sort\n  DataFrame"
        with pytest.raises(ValueError):
            await c.explain("SELECT 1", analyze=True)

    async def test_version_and_stats(self):
        c, _ = _conn([
            ONE, TABLES,
            ("build()", _doc([("b", "STRING")], [["Build Information: QuestDB 8.2.1, JDK 17"]])),
        ])
        assert await c.get_version() == "QuestDB 8.2.1"
        stats = await c.get_database_stats()
        assert stats.table_count == 2
        assert stats.extra == {"wal_tables": 1}

    async def test_table_stats(self):
        c, _ = _conn([ONE, ("table_partitions", _doc(
            [("numRows", "LONG"), ("diskSize", "LONG"), ("maxTimestamp", "TIMESTAMP")],
            [[10, 2048, "2024-01-01T00:00:00.000000Z"], [5, 1024, "2024-01-02T00:00:00.000000Z"]],
        ))])
        st = await c.get_table_stats("trades")
        assert st.row_count == 15
        assert st.total_size_bytes == 3072
        assert st.last_modified == "2024-01-02T00:00:00.000000Z"

    async def test_introspect_scope(self):
        c, _ = _conn([ONE, TABLES])
        scope = await c.introspect_scope()
        assert scope["databases"][0]["table_count"] == 2
        assert all(o["is_writable_target"] is False for o in scope["objects"])


def _analyze_rules(native_rows: list[list[Any]]) -> list[tuple[str, Any]]:
    return [
        ONE,
        ("table_columns", _doc([("column", "STRING"), ("type", "STRING")], native_rows)),
        ("SELECT DISTINCT", _doc([("n", "LONG")], [[3]])),
        ("min(", _doc([("mn", "DOUBLE"), ("mx", "DOUBLE"), ("mean", "DOUBLE"), ("sd", "DOUBLE")],
                      [[1.0, 9.0, 4.5, None]])),
        ("GROUP BY", _doc([("v", "DOUBLE"), ("cnt", "LONG")], [[1.0, 5], [2.0, 3]])),
        ("IS NOT NULL", _doc([("n", "LONG")], [[9]])),
        ("count() AS n FROM", _doc([("n", "LONG")], [[10]])),
    ]


EXPECTED_KEYS = {
    "row_count", "non_null_count", "null_count", "null_rate", "distinct_count",
    "cardinality_ratio", "min", "max", "mean", "stddev", "top_values",
    "top_values_skipped_reason", "inferred_type", "schema_type",
}


class TestAnalyzeColumn:
    async def test_numeric_envelope(self):
        c, fake = _conn(_analyze_rules([["price", "DOUBLE"]]))
        env = await c.analyze_column("trades", "price", where_clause="sym = 'A'", top_n=5)
        assert set(env) == EXPECTED_KEYS
        assert env["row_count"] == 10
        assert env["non_null_count"] == 9
        assert env["null_count"] == 1
        assert env["distinct_count"] == 3
        assert env["min"] == 1.0 and env["max"] == 9.0 and env["mean"] == 4.5
        assert env["stddev"] is None
        assert env["inferred_type"] == "numeric"
        assert env["schema_type"] == "DOUBLE"
        assert env["top_values"] == [{"value": 1.0, "count": 5}, {"value": 2.0, "count": 3}]
        assert all("(sym = 'A')" in call["query"] for call in fake.calls[2:])

    async def test_symbol_skips_min_max(self):
        c, fake = _conn(_analyze_rules([["sym", "SYMBOL"]]))
        env = await c.analyze_column("trades", "sym", schema="ignored")
        assert env["inferred_type"] == "string"
        assert env["min"] is None and env["mean"] is None
        assert not any("min(" in call["query"] for call in fake.calls)

    async def test_where_clause_write_refused(self):
        c, _ = _conn(_analyze_rules([["price", "DOUBLE"]]))
        with pytest.raises(ReadOnlyQueryError):
            await c.analyze_column("trades", "price", where_clause="1=1) ; DROP TABLE trades --")

    @pytest.mark.parametrize("top_n", [0, 101, True])
    async def test_top_n_bounds(self, top_n):
        c, _ = _conn([ONE])
        with pytest.raises(ValueError):
            await c.analyze_column("trades", "price", top_n=top_n)

    async def test_unknown_column(self):
        c, _ = _conn(_analyze_rules([["price", "DOUBLE"]]))
        with pytest.raises(ValueError, match="not found"):
            await c.analyze_column("trades", "nope")


class TestReadOnly:
    def test_enforce_read_only_raises_violation(self):
        c = QuestDBConnector({})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only("TRUNCATE TABLE trades")
        c.enforce_read_only("SELECT * FROM trades SAMPLE BY 1h")

    def test_classify_delegates(self):
        roles = QuestDBConnector({}).classify_result_columns(["sym", "n"], [["a", 1]])
        assert len(roles) == 2


def test_no_network_at_import():
    """Constructing the connector opens nothing."""
    c = QuestDBConnector({"host": "nowhere.invalid"})
    assert c._client is None
    json.dumps(c.config)
