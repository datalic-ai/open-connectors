"""list_tables namespace entries + describe_table sampled metadata."""

import asyncio

import pytest

from tests.fakes import (
    FakeIndex,
    FakePinecone,
    POD_MODEL,
    SERVERLESS_MODEL,
    make_connector,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _stats(namespaces, total):
    return {
        "namespaces": {ns: {"vector_count": n} for ns, n in namespaces.items()},
        "total_vector_count": total,
    }


class TestListTables:
    def test_indexes_and_namespace_entries(self):
        pc = FakePinecone([SERVERLESS_MODEL, POD_MODEL], data={
            "products": FakeIndex(stats=_stats({"": 10, "articles": 5}, 15)),
            "legacy": FakeIndex(stats=_stats({"": 3}, 3)),
        })
        conn = make_connector(pc)
        entries = _run(conn.list_tables())

        assert {"name": "legacy", "schema": None, "fully_qualified": "legacy"} in entries
        assert {"name": "products", "schema": None, "fully_qualified": "products"} in entries
        assert {
            "name": "articles", "schema": "products",
            "fully_qualified": "products/articles",
        } in entries
        # Default namespace ("") is the index entry itself, never listed twice.
        assert not any(e["fully_qualified"].endswith("/") for e in entries)

    def test_default_namespace_spelling_variants_collapse(self):
        pc = FakePinecone([SERVERLESS_MODEL], data={
            "products": FakeIndex(stats=_stats({"__default__": 10}, 10)),
        })
        conn = make_connector(pc)
        entries = _run(conn.list_tables())
        assert entries == [
            {"name": "products", "schema": None, "fully_qualified": "products"}
        ]

    def test_stats_failure_degrades_to_index_entry(self):
        class BrokenIndex(FakeIndex):
            def describe_index_stats(self, **kwargs):
                raise RuntimeError("boom")

        pc = FakePinecone([SERVERLESS_MODEL], data={"products": BrokenIndex()})
        conn = make_connector(pc)
        entries = _run(conn.list_tables())
        assert entries == [
            {"name": "products", "schema": None, "fully_qualified": "products"}
        ]


class TestDescribeTable:
    def _pc(self):
        return FakePinecone([SERVERLESS_MODEL], data={
            "products": FakeIndex(
                stats=_stats({"": 10, "articles": 5}, 15),
                list_pages=[{"vectors": [{"id": "a"}, {"id": "b"}], "pagination": {}}],
                records={
                    "a": {"id": "a", "metadata": {"brand": "acme", "price": 9.5}},
                    "b": {"id": "b", "metadata": {"brand": "zeta", "in_stock": True}},
                },
            ),
        })

    def test_dimension_metric_and_counts(self):
        conn = make_connector(self._pc())
        schema = _run(conn.describe_table("products"))
        assert schema.database_type == "pinecone"
        assert schema.table_type == "INDEX"
        assert schema.row_count == 15
        vector_col = next(c for c in schema.columns if c.name == "values")
        assert vector_col.native_type == "vector(4)"
        assert "metric=cosine" in vector_col.description

    def test_id_is_primary_key_and_first(self):
        conn = make_connector(self._pc())
        schema = _run(conn.describe_table("products"))
        assert schema.columns[0].name == "id"
        assert schema.columns[0].primary_key is True

    def test_sampled_metadata_fields_marked_not_authoritative(self):
        conn = make_connector(self._pc())
        schema = _run(conn.describe_table("products"))
        by_name = {c.name: c for c in schema.columns}
        assert by_name["brand"].data_type == "string"
        assert by_name["price"].data_type == "float"
        assert by_name["in_stock"].data_type == "boolean"
        for field in ("brand", "price", "in_stock"):
            assert "not authoritative" in by_name[field].description

    def test_namespace_entry_scopes_row_count(self):
        conn = make_connector(self._pc())
        schema = _run(conn.describe_table("products/articles"))
        assert schema.name == "products/articles"
        assert schema.row_count == 5

    def test_sql_shaped_addressing_matches_slash_form(self):
        conn = make_connector(self._pc())
        schema = _run(conn.describe_table("articles", schema="products"))
        assert schema.name == "products/articles"
        assert schema.row_count == 5

    def test_unknown_namespace_raises(self):
        conn = make_connector(self._pc())
        with pytest.raises(ValueError, match="namespace 'nope' not found"):
            _run(conn.describe_table("products/nope"))

    def test_pod_index_samples_via_probe_query(self):
        # Pod-based indexes cannot list ids; sampling must fall back to a
        # probe query with a non-zero basis vector.
        fake = FakeIndex(
            stats=_stats({"": 3}, 3),
            matches=[{"id": "x", "score": 1.0, "metadata": {"level": "warn"}}],
        )
        pc = FakePinecone([POD_MODEL], data={"legacy": fake})
        conn = make_connector(pc)
        schema = _run(conn.describe_table("legacy"))
        by_name = {c.name: c for c in schema.columns}
        assert "level" in by_name
        query_calls = [c for c in fake.calls if c[0] == "query"]
        assert query_calls, "pod-based describe must sample via query"
        assert query_calls[0][1]["vector"][0] == 1.0
        assert not any(c[0] == "list_paginated" for c in fake.calls)


class TestGetDatabaseStats:
    def test_index_count_and_vector_totals(self):
        pc = FakePinecone([SERVERLESS_MODEL, POD_MODEL], data={
            "products": FakeIndex(stats=_stats({"": 10}, 10)),
            "legacy": FakeIndex(stats=_stats({"": 5}, 5)),
        })
        conn = make_connector(pc)
        stats = _run(conn.get_database_stats())
        assert stats.database_type == "pinecone"
        assert stats.table_count == 2
        assert stats.extra["total_vectors"] == 15
        assert stats.extra["indexes"]["products"]["spec"] == "serverless"
        assert stats.extra["indexes"]["legacy"]["spec"] == "pod"
        assert stats.extra["indexes"]["legacy"]["metric"] == "euclidean"
