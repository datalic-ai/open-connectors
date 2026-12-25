"""Unit tests for the Firestore connector against an in-memory fake client."""

from __future__ import annotations

import inspect
from datetime import datetime, timezone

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

from datalic_firestore import CAPABILITIES, FirestoreConnector
from tests.fake_firestore import FakeClient

TS = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)


def _docs() -> dict[str, dict]:
    docs = {}
    for i in range(1, 13):
        docs[f"items/i{i:02d}"] = {
            "name": f"item {i}",
            "kind": "a" if i % 3 else "b",
            "n": i,
            "tags": ["x"] if i % 2 else ["y"],
            "meta": {"src": "s1" if i < 7 else "s2"},
            "at": TS,
        }
    docs["items/i05"]["n"] = None
    del docs["items/i06"]["n"]
    docs["items/i01/notes/n1"] = {"text": "hi", "kind": "a"}
    docs["other/o1"] = {"flag": True, "kind": "a"}
    return docs


@pytest.fixture
def fake() -> FakeClient:
    return FakeClient(_docs())


@pytest.fixture
def conn(fake: FakeClient) -> FirestoreConnector:
    return FirestoreConnector({"project_id": "p"}, client=fake)


class TestProtocol:
    def test_protocols(self, conn):
        for proto in (
            DatabaseConnector, SupportsSample, SupportsRowRead, SupportsRowCount,
            SupportsQueryCount, SupportsAnalyzeColumn, SupportsTableStats,
        ):
            assert isinstance(conn, proto), proto.__name__

    def test_analyze_column_accepts_shared_params(self):
        params = inspect.signature(FirestoreConnector.analyze_column).parameters
        for name in ANALYZE_COLUMN_PARAMS:
            assert name in params

    def test_capabilities_read_only(self):
        assert CAPABILITIES.write is False
        assert CAPABILITIES.aggregation is True

    def test_identity(self, conn):
        assert conn.database_type == "firestore"
        assert conn.OBJECT_REF_LEVELS == 2


class TestConnection:
    async def test_connect_and_test(self, conn):
        await conn.connect()
        assert await conn.test_connection() is True

    async def test_test_connection_false_on_error(self):
        class Broken(FakeClient):
            async def collections(self):
                raise RuntimeError("boom")
                yield  # pragma: no cover

        c = FirestoreConnector({}, client=Broken({}))
        assert await c.test_connection() is False

    async def test_disconnect_closes(self, conn, fake):
        await conn.disconnect()
        assert fake.closed is True

    def test_emulator_client_does_not_touch_process_env(self, monkeypatch):
        monkeypatch.delenv("FIRESTORE_EMULATOR_HOST", raising=False)
        c = FirestoreConnector({"project_id": "p", "emulator_host": "localhost:9999"})
        client = c._build_client()
        import os
        assert "FIRESTORE_EMULATOR_HOST" not in os.environ
        assert client._emulator_host == "localhost:9999"
        assert client._target == "localhost:9999"


class TestSchema:
    async def test_list_tables(self, conn):
        tables = await conn.list_tables()
        assert [t["name"] for t in tables] == ["items", "other"]
        assert tables[0]["fully_qualified"] == "(default).items"

    async def test_describe_table(self, conn):
        schema = await conn.describe_table("items")
        cols = {c.name: c for c in schema.columns}
        assert schema.columns[0].name == "_id" and schema.columns[0].primary_key
        assert cols["n"].native_type == "integer" and cols["n"].nullable
        assert cols["name"].data_type == "string" and not cols["name"].nullable
        assert cols["meta"].data_type == "json"
        assert cols["meta.src"].native_type == "string"
        assert cols["at"].data_type == "datetime"
        assert cols["tags"].data_type == "array"
        assert schema.row_count == 12

    async def test_describe_marks_mixed(self, fake, conn):
        fake.docs["items/i02"]["kind"] = 7
        schema = await conn.describe_table("items")
        assert {c.name: c for c in schema.columns}["kind"].native_type == "mixed"

    async def test_qualified_name_accepted(self, conn):
        assert (await conn.count_rows("(default).items")) == 12


class TestExecute:
    async def test_filter_order_limit(self, conn):
        res = await conn.execute({
            "collection": "items", "where": [["kind", "==", "a"], ["n", ">", 2]],
            "order_by": [["n", "desc"]], "limit": 3,
        })
        assert [r["n"] for r in res.rows] == [11, 10, 8]
        assert res.columns[0] == "_id"
        assert res.query_type == "firestore_query"
        assert res.truncated is False

    async def test_composite_or(self, conn):
        res = await conn.execute({
            "collection": "items",
            "where": {"or": [["n", "==", 1], {"and": [["kind", "==", "b"], ["n", ">=", 9]]}]},
        })
        assert sorted(r["_id"] for r in res.rows) == ["i01", "i09", "i12"]

    async def test_max_rows_truncates(self, conn):
        res = await conn.execute({"collection": "items"}, max_rows=5)
        assert res.row_count == 5 and res.truncated is True

    async def test_grid_sort_and_offset(self, conn):
        res = await conn.execute(
            {"collection": "items"}, order_by="name", order_dir="desc", offset=1, max_rows=2,
        )
        assert [r["name"] for r in res.rows] == ["item 8", "item 7"]

    async def test_unknown_sort_direction_raises(self, conn):
        with pytest.raises(ValueError, match="unknown sort direction"):
            await conn.execute({"collection": "items"}, order_dir="sideways")

    async def test_values_are_json_safe(self, conn):
        res = await conn.execute({"collection": "items", "limit": 1})
        assert res.rows[0]["at"] == TS.isoformat()

    async def test_select(self, conn):
        res = await conn.execute({"collection": "items", "select": ["name"], "limit": 1})
        assert set(res.rows[0]) == {"_id", "name"}

    async def test_aggregate_runs_unlimited(self, conn, fake):
        res = await conn.execute({
            "collection": "items",
            "aggregate": {"n": {"count": None}, "s": {"sum": "n"}, "a": {"avg": "n"}},
        }, max_rows=2)
        row = res.rows[0]
        assert row["n"] == 12 and row["s"] == 78 - 5 - 6
        assert row["a"] == pytest.approx((78 - 11) / 10)
        # max_rows must not cap the aggregated population.
        assert fake.calls[-1][2] is None

    async def test_subcollection_and_group(self, conn):
        sub = await conn.execute({"collection": "items/i01/notes"})
        assert sub.rows[0]["text"] == "hi"
        grp = await conn.execute({"collection": "notes", "collection_group": True})
        assert grp.rows[0]["_path"] == "items/i01/notes/n1"

    async def test_string_payload(self, conn):
        res = await conn.execute('{"collection": "other"}')
        assert res.rows[0]["flag"] is True

    async def test_write_refused_before_client(self, conn, fake):
        with pytest.raises(ReadOnlyQueryError):
            await conn.execute({"collection": "items", "delete": True})
        assert fake.calls == []

    async def test_execute_query_alias(self, conn):
        res = await conn.execute_query({"collection": "other"})
        assert res.row_count == 1


class TestBrowse:
    async def test_read_rows_pages_in_id_order(self, conn):
        page = await conn.read_rows("items", limit=3, offset=3)
        assert [r["_id"] for r in page.rows] == ["i04", "i05", "i06"]

    async def test_read_rows_desc(self, conn):
        page = await conn.read_rows("items", limit=2, order_dir="desc")
        assert [r["_id"] for r in page.rows] == ["i12", "i11"]

    async def test_read_rows_by_field(self, conn):
        page = await conn.read_rows("items", limit=2, order_by="n")
        assert [r["n"] for r in page.rows] == [None, 1]

    async def test_sample(self, conn):
        assert (await conn.sample("items", limit=2)).row_count == 2

    async def test_count_rows_and_query(self, conn):
        assert await conn.count_rows("items") == 12
        assert await conn.count_query({"collection": "items", "where": [["kind", "==", "b"]]}) == 4
        assert await conn.count_query({"collection": "items", "limit": 5}) == 5
        assert await conn.count_query({"collection": "items", "aggregate": {"n": {"count": None}}}) == 1

    async def test_count_query_guarded(self, conn):
        with pytest.raises(ReadOnlyQueryError):
            await conn.count_query({"collection": "items", "update": {}})


class TestAnalyzeColumn:
    async def test_numeric(self, conn):
        env = await conn.analyze_column("items", "n")
        assert set(env) == {
            "row_count", "non_null_count", "null_count", "null_rate", "distinct_count",
            "cardinality_ratio", "min", "max", "mean", "stddev", "top_values",
            "top_values_skipped_reason", "inferred_type", "schema_type",
        }
        assert env["row_count"] == 12
        assert env["non_null_count"] == 10
        assert env["null_count"] == 2
        assert env["min"] == 1 and env["max"] == 12
        assert env["mean"] == pytest.approx(67 / 10)
        assert env["stddev"] is not None
        assert env["inferred_type"] == "numeric" and env["schema_type"] == "integer"
        assert env["distinct_count"] == 10

    async def test_string_top_values(self, conn):
        env = await conn.analyze_column("items", "kind", top_n=2)
        assert env["top_values"][0] == {"value": "a", "count": 8}
        assert env["inferred_type"] == "string"
        assert env["mean"] is None

    async def test_where_clause(self, conn):
        env = await conn.analyze_column("items", "n", where_clause='[["kind", "==", "b"]]')
        assert env["row_count"] == 4 and env["max"] == 12

    async def test_nested_field(self, conn):
        env = await conn.analyze_column("items", "meta.src")
        assert env["distinct_count"] == 2

    async def test_where_clause_guarded(self, conn):
        with pytest.raises(ReadOnlyQueryError):
            await conn.analyze_column("items", "n", where_clause='[["n", "$where", 1]]')

    async def test_bad_where_json(self, conn):
        with pytest.raises(ValueError, match="JSON"):
            await conn.analyze_column("items", "n", where_clause="kind = 'b'")

    @pytest.mark.parametrize("top_n", [0, 101, True])
    async def test_top_n_bounds(self, conn, top_n):
        with pytest.raises(ValueError):
            await conn.analyze_column("items", "n", top_n=top_n)

    async def test_high_cardinality_flag(self, conn):
        env = await conn.analyze_column("items", "name", top_n=1)
        assert "high cardinality" in env["top_values_skipped_reason"]

    async def test_empty_field(self, conn):
        env = await conn.analyze_column("items", "absent")
        assert env["top_values"] is None
        assert env["top_values_skipped_reason"] == "field has zero distinct values"

    async def test_scan_cap_limits_values_read(self, fake):
        c = FirestoreConnector({"analyze_scan_limit": 3}, client=fake)
        env = await c.analyze_column("items", "kind")
        assert env["row_count"] == 12  # exact, server-side
        assert sum(t["count"] for t in env["top_values"]) == 3  # sampled


class TestMetadata:
    async def test_stats(self, conn):
        stats = await conn.get_database_stats()
        assert stats.table_count == 2 and stats.database_name == "(default)"
        ts = await conn.get_table_stats("items")
        assert ts.row_count == 12
        assert "Cloud Firestore" in await conn.get_version()

    async def test_introspect_scope(self, conn):
        scope = await conn.introspect_scope()
        assert scope["databases"][0]["table_count"] == 2
        assert all(o["is_writable_target"] is False for o in scope["objects"])

    def test_enforce_read_only(self, conn):
        conn.enforce_read_only({"collection": "items"})
        with pytest.raises(ReadOnlyViolationError):
            conn.enforce_read_only({"collection": "items", "set": {"a": 1}})

    def test_classify_result_columns(self, conn):
        roles = conn.classify_result_columns(
            [{"name": "kind", "type": "string"}, {"name": "n", "type": "integer"}],
            [["a", 1], ["b", 2]],
        )
        assert len(roles) == 2
