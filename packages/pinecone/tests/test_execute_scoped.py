"""execute_scoped: filter AND-merge, client-side field mask, fail-closed refusals."""

import asyncio

import pytest

from tests.fakes import FakeIndex, FakePinecone, SERVERLESS_MODEL, make_connector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


_MATCHES = [
    {
        "id": "a",
        "score": 0.9,
        "metadata": {"brand": "acme", "price": 9.5, "tenant_id": "t1"},
    },
]

SCOPE = {
    "filter": [{"tenant_id": {"$eq": "t1"}}],
    "visible_fields": ["id", "score", "brand"],
}


def _conn():
    pc = FakePinecone(
        [SERVERLESS_MODEL], data={"products": FakeIndex(matches=_MATCHES)}
    )
    return make_connector(pc), pc


QUERY = {"op": "query", "index": "products", "vector": [0.1, 0.2, 0.3, 0.4]}


class TestScopedQuery:
    def test_scope_filter_applied_when_user_has_none(self):
        conn, pc = _conn()
        _run(conn.execute_scoped(QUERY, {"products": SCOPE}))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["filter"] == {"tenant_id": {"$eq": "t1"}}

    def test_user_filter_and_merges_with_scope(self):
        conn, pc = _conn()
        query = {**QUERY, "filter": {"brand": {"$eq": "acme"}}}
        _run(conn.execute_scoped(query, {"products": SCOPE}))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["filter"] == {"$and": [
            {"brand": {"$eq": "acme"}},
            {"tenant_id": {"$eq": "t1"}},
        ]}

    def test_masked_fields_stripped_from_rows(self):
        conn, _ = _conn()
        response = _run(conn.execute_scoped(QUERY, {"products": SCOPE}))
        row = response.rows[0]
        assert row["id"] == "a"
        assert row["brand"] == "acme"
        assert row["score_kind"] == "similarity"
        assert "price" not in row  # masked
        assert "tenant_id" not in row  # masked
        assert "price" not in response.columns

    def test_include_values_forced_off(self):
        conn, pc = _conn()
        _run(conn.execute_scoped({**QUERY, "include_values": True}, {"products": SCOPE}))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["include_values"] is False

    def test_unscoped_index_runs_plain(self):
        conn, pc = _conn()
        response = _run(conn.execute_scoped(QUERY, {"other-index": SCOPE}))
        _, kwargs = pc.data["products"].calls[-1]
        assert "filter" not in kwargs
        assert "tenant_id" in response.rows[0]  # no mask applied

    def test_json_string_query_accepted(self):
        conn, pc = _conn()
        _run(conn.execute_scoped(
            '{"op": "query", "index": "products", "vector": [0.1, 0.2, 0.3, 0.4]}',
            {"products": SCOPE},
        ))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["filter"] == {"tenant_id": {"$eq": "t1"}}


class TestNamespaceScopes:
    def test_namespace_scope_applies_to_that_namespace(self):
        conn, pc = _conn()
        query = {**QUERY, "index": "products/articles"}
        _run(conn.execute_scoped(query, {"products/articles": SCOPE}))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["filter"] == {"tenant_id": {"$eq": "t1"}}
        assert kwargs["namespace"] == "articles"

    def test_namespace_scope_does_not_leak_to_other_namespaces(self):
        conn, pc = _conn()
        query = {**QUERY, "index": "products/other"}
        _run(conn.execute_scoped(query, {"products/articles": SCOPE}))
        _, kwargs = pc.data["products"].calls[-1]
        assert "filter" not in kwargs

    def test_index_scope_covers_every_namespace(self):
        conn, pc = _conn()
        query = {**QUERY, "index": "products/articles"}
        _run(conn.execute_scoped(query, {"products": SCOPE}))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["filter"] == {"tenant_id": {"$eq": "t1"}}

    def test_index_and_namespace_scopes_both_apply_narrowing(self):
        conn, pc = _conn()
        ns_scope = {
            "filter": [{"region": {"$eq": "eu"}}],
            "visible_fields": ["id", "score", "brand", "price"],
        }
        query = {**QUERY, "index": "products/articles"}
        response = _run(conn.execute_scoped(
            query, {"products": SCOPE, "products/articles": ns_scope}
        ))
        _, kwargs = pc.data["products"].calls[-1]
        assert kwargs["filter"] == {"$and": [
            {"tenant_id": {"$eq": "t1"}},
            {"region": {"$eq": "eu"}},
        ]}
        # Visible fields intersect: SCOPE has brand, ns_scope has brand+price.
        assert "brand" in response.rows[0]
        assert "price" not in response.rows[0]


class TestScopedRefusals:
    @pytest.mark.parametrize("op", ["fetch", "list", "describe_stats"])
    def test_unfilterable_ops_refused_on_scoped_target(self, op):
        # Pinecone applies metadata filters only on 'query'; these reads
        # cannot carry the policy's row filter — inexpressible, refused.
        conn, _ = _conn()
        query = {"op": op, "index": "products", "ids": ["a"]}
        with pytest.raises(ValueError, match="refused on access-policy-scoped"):
            _run(conn.execute_scoped(query, {"products": SCOPE}))

    def test_malformed_scope_refused(self):
        conn, _ = _conn()
        with pytest.raises(ValueError, match="malformed scope"):
            _run(conn.execute_scoped(QUERY, {"products": {"filter": "not-a-list"}}))

    def test_unparseable_string_query_refused(self):
        conn, _ = _conn()
        with pytest.raises(ValueError, match="could not be parsed"):
            _run(conn.execute_scoped("{not json", {"products": SCOPE}))
