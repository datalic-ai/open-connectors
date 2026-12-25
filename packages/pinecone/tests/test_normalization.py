"""Result normalization: score labeling, metadata flattening, cursor mapping."""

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


_MATCHES = [
    {
        "id": "a",
        "score": 0.97,
        "values": [0.1, 0.2, 0.3, 0.4],
        "metadata": {"brand": "acme", "price": 12.5, "in_stock": True},
    },
    {
        "id": "b",
        "score": 0.91,
        "values": [0.2, 0.2, 0.3, 0.4],
        "metadata": {"brand": "zeta", "tags": ["x", "y"]},
    },
]


def _conn(matches=None, index_model=None):
    model = index_model or SERVERLESS_MODEL
    pc = FakePinecone(
        [model], data={model["name"]: FakeIndex(matches=matches or _MATCHES)}
    )
    return make_connector(pc), pc


class TestQueryRows:
    def test_rows_carry_id_score_score_kind_and_flat_metadata(self):
        conn, _ = _conn()
        response = _run(conn.execute({
            "op": "query", "index": "products", "vector": [0.1, 0.2, 0.3, 0.4],
        }))
        assert response.row_count == 2
        row = response.rows[0]
        assert row["id"] == "a"
        assert row["score"] == 0.97
        assert row["score_kind"] == "similarity"  # cosine index
        assert row["brand"] == "acme"
        assert row["price"] == 12.5
        assert row["in_stock"] is True

    def test_vectors_excluded_unless_requested(self):
        conn, _ = _conn()
        response = _run(conn.execute({
            "op": "query", "index": "products", "vector": [0.1, 0.2, 0.3, 0.4],
        }))
        assert all("values" not in row for row in response.rows)

    def test_include_values_returns_vectors(self):
        conn, _ = _conn()
        response = _run(conn.execute({
            "op": "query", "index": "products",
            "vector": [0.1, 0.2, 0.3, 0.4], "include_values": True,
        }))
        assert response.rows[0]["values"] == [0.1, 0.2, 0.3, 0.4]

    def test_euclidean_index_labels_distance(self):
        conn, _ = _conn(index_model=POD_MODEL)
        response = _run(conn.execute({
            "op": "query", "index": "legacy", "vector": [0.1, 0.2, 0.3, 0.4],
        }))
        assert response.rows[0]["score_kind"] == "distance"

    def test_metadata_key_colliding_with_driver_key_is_rekeyed(self):
        matches = [{"id": "a", "score": 0.5, "metadata": {"score": "user-value"}}]
        conn, _ = _conn(matches=matches)
        response = _run(conn.execute({
            "op": "query", "index": "products", "vector": [0.1, 0.2, 0.3, 0.4],
        }))
        row = response.rows[0]
        assert row["score"] == 0.5  # driver similarity score wins the key
        assert row["metadata.score"] == "user-value"  # user field kept, re-keyed

    def test_response_metadata(self):
        conn, _ = _conn()
        response = _run(conn.execute({
            "op": "query", "index": "products", "vector": [0.1, 0.2, 0.3, 0.4],
        }))
        assert response.database_type == "pinecone"
        assert response.query_type == "vector_query"
        assert response.columns[0] == "id"

    def test_filter_and_top_k_passed_through(self):
        conn, pc = _conn()
        _run(conn.execute({
            "op": "query", "index": "products", "vector": [0.1, 0.2, 0.3, 0.4],
            "top_k": 7, "filter": {"brand": {"$eq": "acme"}},
        }))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["top_k"] == 7
        assert kwargs["filter"] == {"brand": {"$eq": "acme"}}

    def test_top_k_defaults_to_max_rows(self):
        conn, pc = _conn()
        _run(conn.execute(
            {"op": "query", "index": "products", "vector": [0.1, 0.2, 0.3, 0.4]},
            max_rows=25,
        ))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["top_k"] == 25


class TestFetch:
    def test_fetch_by_ids(self):
        pc = FakePinecone([SERVERLESS_MODEL], data={"products": FakeIndex(
            records={
                "a": {"id": "a", "values": [1, 2, 3, 4], "metadata": {"brand": "acme"}},
                "b": {"id": "b", "values": [4, 3, 2, 1], "metadata": {"brand": "zeta"}},
            }
        )})
        conn = make_connector(pc)
        response = _run(conn.execute({
            "op": "fetch", "index": "products", "ids": ["b", "a"],
        }))
        assert [r["id"] for r in response.rows] == ["b", "a"]  # caller id order
        assert response.rows[0]["brand"] == "zeta"
        assert all("values" not in r for r in response.rows)

    def test_fetch_requires_ids(self):
        conn, _ = _conn()
        with pytest.raises(ValueError, match="requires 'ids'"):
            _run(conn.execute({"op": "fetch", "index": "products"}))

    def test_fetch_rejects_empty_ids(self):
        conn, _ = _conn()
        with pytest.raises(ValueError, match="requires 'ids'"):
            _run(conn.execute({"op": "fetch", "index": "products", "ids": []}))


class TestListCursor:
    def _paged_conn(self):
        pages = [
            {"vectors": [{"id": "a"}, {"id": "b"}], "pagination": {"next": "page-1"}},
            {"vectors": [{"id": "c"}], "pagination": {}},
        ]
        pc = FakePinecone(
            [SERVERLESS_MODEL], data={"products": FakeIndex(list_pages=pages)}
        )
        return make_connector(pc), pc

    def test_pagination_token_maps_to_next_cursor(self):
        conn, _ = self._paged_conn()
        response = _run(conn.execute({"op": "list", "index": "products"}))
        assert [r["id"] for r in response.rows] == ["a", "b"]
        assert response.next_cursor == "page-1"
        assert response.truncated is True

    def test_cursor_argument_resumes_from_token(self):
        conn, pc = self._paged_conn()
        response = _run(conn.execute(
            {"op": "list", "index": "products"}, cursor="page-1"
        ))
        assert [r["id"] for r in response.rows] == ["c"]
        assert response.next_cursor is None
        assert response.truncated is False
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["pagination_token"] == "page-1"

    def test_pod_based_list_refused_loudly(self):
        pc = FakePinecone([POD_MODEL], data={"legacy": FakeIndex()})
        conn = make_connector(pc)
        with pytest.raises(ValueError, match="serverless-only"):
            _run(conn.execute({"op": "list", "index": "legacy"}))


class TestDescribeStats:
    def test_per_namespace_rows_and_total(self):
        pc = FakePinecone([SERVERLESS_MODEL], data={"products": FakeIndex(stats={
            "namespaces": {"": {"vector_count": 10}, "articles": {"vector_count": 5}},
            "total_vector_count": 15,
        })})
        conn = make_connector(pc)
        response = _run(conn.execute({"op": "describe_stats", "index": "products"}))
        assert response.columns == ["namespace", "vector_count"]
        assert {r["namespace"]: r["vector_count"] for r in response.rows} == {
            "(default)": 10, "articles": 5,
        }
        assert response.total_row_count == 15
