"""execute_scoped() — run an op with policy-scoped collections.

Uses the fake client end-to-end (the mask is enforced on rows, so stubbing
execute would miss the point). The guarantees pinned here:

- the policy where clause is AND-merged into the caller's where — the
  caller can narrow but never widen past the policy;
- result rows are masked to the scope's visible fields (id/score survive;
  a masked metadata field or document never leaves the driver);
- peek on a scoped collection is rewritten to a filtered get — Chroma's
  peek cannot filter;
- count under a row-filtered scope is refused — Chroma's count cannot
  filter, so it would count hidden rows (fail closed);
- count under a mask-only scope passes through;
- requesting raw embeddings on a scoped collection is refused;
- write ops on a scoped collection are refused;
- an unscoped collection delegates to the plain execute path unchanged;
- a malformed scope document is refused, not guessed at.
"""

from __future__ import annotations

import asyncio

import pytest

from tests.conftest import make_connector


# Scope as apply_access_policy composes it: tenant row filter, tenant_id and
# document masked ("featured" also hidden).
SCOPE = {
    "where": {"topic": {"$eq": "storage"}},
    "fields": ["id", "topic", "year"],
}
SCOPES = {"articles": SCOPE}

MASK_ONLY_SCOPES = {"articles": {"where": None, "fields": ["id", "topic", "year"]}}


def _run(coro):
    return asyncio.run(coro)


# --- where merge ---


def test_policy_where_and_merged_into_caller_where(connector):
    _run(connector.execute_scoped({
        "collection": "articles", "op": "get",
        "where": {"year": {"$gte": 2025}},
    }, SCOPES))
    col = connector._client.get_collection("articles")
    _, kwargs = col.calls[0]
    assert kwargs["where"] == {"$and": [
        {"year": {"$gte": 2025}},
        {"topic": {"$eq": "storage"}},
    ]}


def test_absent_caller_where_still_filtered(connector):
    resp = _run(connector.execute_scoped(
        {"collection": "articles", "op": "get"}, SCOPES
    ))
    assert sorted(r["id"] for r in resp.rows) == ["a1", "a3"]


def test_query_op_gets_policy_filter_too(connector):
    resp = _run(connector.execute_scoped({
        "collection": "articles", "op": "query",
        "query_embeddings": [[0.0, 1.0, 0.0, 0.0]],
    }, SCOPES))
    # a2 (topic=indexing) is closest to the vector but filtered out by policy.
    assert all(r["topic"] == "storage" for r in resp.rows)
    assert getattr(resp, "score_kind", None) == "distance"


# --- column mask on rows ---


def test_masked_fields_never_leave_the_driver(connector):
    resp = _run(connector.execute_scoped(
        {"collection": "articles", "op": "get"}, SCOPES
    ))
    for row in resp.rows:
        assert "featured" not in row
        assert "document" not in row
        assert set(row) <= {"id", "topic", "year"}
    assert "document" not in resp.columns


def test_score_survives_the_mask_on_query(connector):
    resp = _run(connector.execute_scoped({
        "collection": "articles", "op": "query",
        "query_embeddings": [[1.0, 0.0, 0.0, 0.0]],
    }, SCOPES))
    assert all("score" in r and "id" in r for r in resp.rows)


# --- peek / count under scope ---


def test_peek_rewritten_to_filtered_get(connector):
    resp = _run(connector.execute_scoped(
        {"collection": "articles", "op": "peek", "limit": 5}, SCOPES
    ))
    col = connector._client.get_collection("articles")
    op, kwargs = col.calls[0]
    assert op == "get"  # peek cannot filter — rewritten
    assert kwargs["where"] == {"topic": {"$eq": "storage"}}
    assert sorted(r["id"] for r in resp.rows) == ["a1", "a3"]


def test_count_refused_under_row_filtered_scope(connector):
    with pytest.raises(ValueError, match="fail closed"):
        _run(connector.execute_scoped(
            {"collection": "articles", "op": "count"}, SCOPES
        ))


def test_count_allowed_under_mask_only_scope(connector):
    resp = _run(connector.execute_scoped(
        {"collection": "articles", "op": "count"}, MASK_ONLY_SCOPES
    ))
    assert resp.rows == [{"count": 3}]


# --- refusals ---


def test_embeddings_include_refused_on_scoped_collection(connector):
    with pytest.raises(ValueError, match="embeddings"):
        _run(connector.execute_scoped({
            "collection": "articles", "op": "get",
            "include": ["metadatas", "embeddings"],
        }, SCOPES))


@pytest.mark.parametrize("op", ["add", "update", "upsert", "delete"])
def test_write_ops_refused_on_scoped_collection(op):
    connector = make_connector(read_only=False)
    with pytest.raises(ValueError, match="fail closed"):
        _run(connector.execute_scoped({
            "collection": "articles", "op": op, "ids": ["a1"],
        }, SCOPES))


def test_unknown_op_raises_on_scoped_collection(connector):
    with pytest.raises(ValueError, match="unknown op"):
        _run(connector.execute_scoped(
            {"collection": "articles", "op": "scan"}, SCOPES
        ))


def test_malformed_scope_is_refused(connector):
    with pytest.raises(ValueError, match="malformed scope"):
        _run(connector.execute_scoped(
            {"collection": "articles", "op": "get"},
            {"articles": {"filter": []}},  # wrong shape (not this dialect's)
        ))


# --- unscoped passthrough ---


def test_unscoped_collection_delegates_to_plain_execute(connector):
    resp = _run(connector.execute_scoped(
        {"collection": "articles", "op": "get"}, {"other": SCOPE}
    ))
    # No scope for "articles": all rows, all fields.
    assert len(resp.rows) == 3
    assert any("featured" in r for r in resp.rows)


def test_json_string_accepted(connector):
    resp = _run(connector.execute_scoped(
        '{"collection": "articles", "op": "get"}', SCOPES
    ))
    assert sorted(r["id"] for r in resp.rows) == ["a1", "a3"]
