"""Connection surface: list_tables, describe_table, vector_search, stats.

- list_tables handles both chromadb return shapes (collection objects and
  bare name strings) and follows the {name, schema, fully_qualified} contract;
- describe_table reports count, embedding dimension, distance metric, and a
  metadata-field schema sampled from peek() — with bool checked before int
  (isinstance(True, int) is True);
- vector_search is a thin wrapper over the query op (SupportsVectorSearch);
- get_version falls back to the client library version when the client has
  no server version call.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import SupportsVectorSearch

from datalic_chroma import ChromaConnector

from tests.conftest import ARTICLES_METADATA, ARTICLES_RECORDS, FakeCollection, make_connector


def _run(coro):
    return asyncio.run(coro)


# --- list_tables ---


def test_list_tables_contract(connector):
    tables = _run(connector.list_tables())
    assert tables == [
        {"name": "articles", "schema": None, "fully_qualified": "articles"}
    ]


def test_list_tables_handles_name_strings():
    """Some chromadb versions return bare names from list_collections()."""
    connector = make_connector(list_returns_names=True)
    tables = _run(connector.list_tables())
    assert [t["name"] for t in tables] == ["articles"]


# --- describe_table ---


def test_describe_table_reports_count_dimension_and_metric(connector):
    schema = _run(connector.describe_table("articles"))
    assert schema.table_type == "COLLECTION"
    assert schema.row_count == 3
    embedding = next(c for c in schema.columns if c.name == "embedding")
    assert embedding.native_type == "vector(4)"
    assert "cosine" in embedding.description


def test_describe_table_metadata_field_schema(connector):
    schema = _run(connector.describe_table("articles"))
    by_name = {c.name: c for c in schema.columns}
    assert by_name["id"].primary_key is True
    assert by_name["topic"].data_type == "string"
    assert by_name["year"].data_type == "integer"
    # bool before int: featured is True/False and must not classify as integer
    assert by_name["featured"].data_type == "boolean"
    assert by_name["document"].data_type == "string"


def test_describe_table_mixed_type_field_degrades_to_string():
    col = FakeCollection("mixed", records=[
        {"id": "m1", "embedding": [1.0], "metadata": {"v": 1}},
        {"id": "m2", "embedding": [0.5], "metadata": {"v": "one"}},
    ])
    connector = make_connector([col])
    schema = _run(connector.describe_table("mixed"))
    by_name = {c.name: c for c in schema.columns}
    assert by_name["v"].data_type == "string"


def test_describe_empty_collection_has_unknown_dimension():
    connector = make_connector([FakeCollection("empty")])
    schema = _run(connector.describe_table("empty"))
    embedding = next(c for c in schema.columns if c.name == "embedding")
    assert embedding.native_type == "vector(?)"
    assert schema.row_count == 0


# --- vector_search (SupportsVectorSearch) ---


def test_connector_satisfies_vector_search_protocol(connector):
    assert isinstance(connector, SupportsVectorSearch)


def test_vector_search_is_a_thin_wrapper_over_query(connector):
    resp = _run(connector.vector_search(
        "articles", [1.0, 0.0, 0.0, 0.0], top_k=2,
        filter={"topic": {"$eq": "storage"}},
    ))
    col = connector._client.get_collection("articles")
    op, kwargs = col.calls[0]
    assert op == "query"
    assert kwargs["query_embeddings"] == [[1.0, 0.0, 0.0, 0.0]]
    assert kwargs["n_results"] == 2
    assert kwargs["where"] == {"topic": {"$eq": "storage"}}
    assert [r["id"] for r in resp.rows] == ["a1", "a3"]
    assert getattr(resp, "score_kind", None) == "distance"


def test_vector_search_rejects_empty_vector(connector):
    with pytest.raises(ValueError, match="non-empty"):
        _run(connector.vector_search("articles", []))


# --- version / stats ---


def test_get_version_uses_server_call(connector):
    assert _run(connector.get_version()) == "Chroma 9.9-test"


def test_get_version_falls_back_to_client_library():
    import chromadb

    connector = make_connector()
    connector._client.get_version = None  # not callable → fallback
    version = _run(connector.get_version())
    assert chromadb.__version__ in version


def test_get_database_stats_rolls_up_collections():
    cols = [
        FakeCollection("articles", records=[dict(r) for r in ARTICLES_RECORDS],
                       metadata=dict(ARTICLES_METADATA)),
        FakeCollection("notes", records=[{"id": "n1", "embedding": [0.1]}]),
    ]
    connector = make_connector(cols)
    stats = _run(connector.get_database_stats())
    assert stats.table_count == 2
    assert stats.extra["total_records"] == 4
    assert stats.database_type == "chroma"


def test_sample_uses_peek(connector):
    resp = _run(connector.sample("articles", limit=2))
    assert [r["id"] for r in resp.rows] == ["a1", "a2"]
    col = connector._client.get_collection("articles")
    assert col.calls[0] == ("peek", {"limit": 2})


# --- connect() config validation (no client construction needed) ---


def test_unknown_mode_raises():
    connector = ChromaConnector({"mode": "quantum"})
    with pytest.raises(ValueError, match="unknown Chroma mode"):
        _run(connector.connect())


def test_persistent_mode_without_path_raises():
    connector = ChromaConnector({"mode": "persistent"})
    with pytest.raises(ValueError, match="path"):
        _run(connector.connect())
