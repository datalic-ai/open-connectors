"""execute_scoped() — run a search with the target index's policy scope.

No live cluster: a stub client records the search body, following the test
style of the other query tests. The guarantees pinned here:

- the user's query is WRAPPED, never parsed: the composed query is exactly
  ``{"bool": {"must": [<user query>], "filter": [<scope clauses>]}}``, so
  the row filter applies before anything sees a document;
- an absent user query is valid and becomes ``match_all`` inside the same
  wrapper (explicit presence check — never an ``or``-falsy fallback);
- ``_source`` is forced to the scope's inclusion mask, overriding any
  user-supplied ``_source`` — a masked field cannot be re-requested;
- aggregations pass through and inherit the filtered context;
- ``size`` is capped at ``max_rows``;
- an unscoped target runs the payload unchanged through execute();
- fail-closed refusals: multi-index / wildcard / ``_all`` targets that
  could touch a scoped index, ``terms`` lookups reading a scoped index,
  mask-bypassing body features (``script_fields``, ``stored_fields``,
  ``fields``, ``docvalue_fields``, ``highlight``, ``pit``), and
  unclassifiable payloads or scope entries.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from datalic_opensearch.connector import OpenSearchConnector


# Scope exactly as apply_access_policy composes it: AND-ed row-filter
# clauses plus the _source inclusion mask ("ssn" is denied).
SCOPE = {
    "filter": [{"term": {"tenant_id": "acme-42"}}],
    "source_includes": ["_id", "name", "email", "score"],
}

# Keyed by the LISTED name — OpenSearch's list_tables returns the bare
# index name (fully_qualified == name).
SCOPES = {"orders": SCOPE}


class _FakeSearchClient:
    """Records the arguments passed to .search() and returns no hits."""

    def __init__(self) -> None:
        self.calls: list[dict] = []

    async def search(self, index=None, body=None, **kwargs):
        self.calls.append({"index": index, "body": body})
        return {"hits": {"hits": [], "total": {"value": 0}}}


def _conn() -> OpenSearchConnector:
    c = OpenSearchConnector.__new__(OpenSearchConnector)
    c._client = _FakeSearchClient()
    return c


def _run(conn, query, scopes=SCOPES, max_rows: int = 1000):
    return asyncio.new_event_loop().run_until_complete(
        conn.execute_scoped(query, scopes, max_rows=max_rows)
    )


# ── Wrap shape ────────────────────────────────────────────────────────────


def test_user_query_is_wrapped_with_scope_filters():
    c = _conn()
    user = {"match": {"status": "done"}}
    _run(c, {"index": "orders", "query": user})
    body = c._client.calls[0]["body"]
    # Exact wrap shape: user query under must, scope clauses under filter.
    assert body["query"] == {
        "bool": {
            "must": [{"match": {"status": "done"}}],
            "filter": [{"term": {"tenant_id": "acme-42"}}],
        }
    }
    assert c._client.calls[0]["index"] == "orders"


def test_absent_user_query_becomes_match_all_still_filtered():
    # Empty-but-valid: no "query" key means match_all, and the scope filter
    # STILL applies — presence is checked explicitly, never via truthiness.
    c = _conn()
    _run(c, {"index": "orders"})
    body = c._client.calls[0]["body"]
    assert body["query"] == {
        "bool": {
            "must": [{"match_all": {}}],
            "filter": [{"term": {"tenant_id": "acme-42"}}],
        }
    }


def test_present_but_empty_query_is_forwarded_not_replaced():
    # A present-and-empty query is the user's payload, not an absent one —
    # it is wrapped as-is (the or-falsy bug this pins would have silently
    # swapped it for match_all).
    c = _conn()
    _run(c, {"index": "orders", "query": {}})
    body = c._client.calls[0]["body"]
    assert body["query"]["bool"]["must"] == [{}]


def test_source_mask_is_forced():
    c = _conn()
    _run(c, {"index": "orders", "query": {"match_all": {}}})
    body = c._client.calls[0]["body"]
    assert body["_source"] == {"includes": ["_id", "name", "email", "score"]}
    assert "ssn" not in body["_source"]["includes"]


def test_user_source_is_overridden_by_the_mask():
    # The user asked for the denied field via _source — the mask wins.
    c = _conn()
    _run(c, {"index": "orders", "query": {"match_all": {}}, "_source": ["ssn"]})
    body = c._client.calls[0]["body"]
    assert body["_source"] == {"includes": ["_id", "name", "email", "score"]}


def test_multiple_scope_filters_all_land_under_bool_filter():
    c = _conn()
    scope = {
        "filter": [
            {"term": {"tenant_id": "acme-42"}},
            {"range": {"created": {"gte": "2026-01-01"}}},
        ],
        "source_includes": ["_id", "name"],
    }
    _run(c, {"index": "orders"}, scopes={"orders": scope})
    body = c._client.calls[0]["body"]
    # bool.filter is AND semantics — every clause applies.
    assert body["query"]["bool"]["filter"] == scope["filter"]


def test_aggregations_pass_through_and_inherit_the_filtered_context():
    c = _conn()
    aggs = {"by_status": {"terms": {"field": "status"}}}
    _run(c, {"index": "orders", "size": 0, "aggs": aggs})
    body = c._client.calls[0]["body"]
    # The aggs ride unchanged in the same body as the wrapped/filtered
    # query, so they aggregate only the filtered documents.
    assert body["aggs"] == aggs
    assert body["query"]["bool"]["filter"] == [{"term": {"tenant_id": "acme-42"}}]
    assert body["size"] == 0


def test_json_string_payload_is_accepted():
    c = _conn()
    _run(c, json.dumps({"index": "orders", "query": {"match_all": {}}}))
    body = c._client.calls[0]["body"]
    assert body["query"]["bool"]["filter"] == [{"term": {"tenant_id": "acme-42"}}]


def test_size_is_capped_at_max_rows():
    c = _conn()
    _run(c, {"index": "orders", "size": 50000}, max_rows=100)
    assert c._client.calls[0]["body"]["size"] == 100


def test_size_within_max_rows_is_kept():
    c = _conn()
    _run(c, {"index": "orders", "size": 7}, max_rows=100)
    assert c._client.calls[0]["body"]["size"] == 7


def test_caller_query_dict_is_not_mutated():
    c = _conn()
    query = {"index": "orders", "query": {"match": {"status": "done"}}}
    snapshot = json.loads(json.dumps(query))
    _run(c, query)
    assert query == snapshot


# ── Unscoped targets ─────────────────────────────────────────────────────


def test_unscoped_target_runs_payload_unchanged():
    c = _conn()
    user = {"match": {"status": "done"}}
    _run(c, {"index": "customers", "query": user})
    body = c._client.calls[0]["body"]
    # No wrap, no forced _source — a plain execute() of the user's body.
    assert body["query"] == user
    assert "_source" not in body
    assert c._client.calls[0]["index"] == "customers"


def test_unscoped_multi_index_target_passes_through():
    c = _conn()
    _run(c, {"index": "logs,metrics", "query": {"match_all": {}}})
    assert c._client.calls[0]["index"] == "logs,metrics"


# ── Fail-closed refusals ─────────────────────────────────────────────────


def test_multi_index_target_touching_a_scoped_index_is_refused():
    with pytest.raises(ValueError, match="fail closed"):
        _run(_conn(), {"index": "orders,customers", "query": {"match_all": {}}})


def test_index_list_touching_a_scoped_index_is_refused():
    with pytest.raises(ValueError, match="fail closed"):
        _run(_conn(), {"index": ["customers", "orders"]})


def test_wildcard_target_matching_a_scoped_index_is_refused():
    with pytest.raises(ValueError, match="fail closed"):
        _run(_conn(), {"index": "ord*", "query": {"match_all": {}}})


def test_all_target_is_refused_when_scopes_exist():
    with pytest.raises(ValueError, match="fail closed"):
        _run(_conn(), {"index": "_all"})


def test_star_target_is_refused_when_scopes_exist():
    with pytest.raises(ValueError, match="fail closed"):
        _run(_conn(), {"index": "*"})


@pytest.mark.parametrize(
    "feature,value",
    [
        ("script_fields", {"x": {"script": {"source": "doc['ssn'].value"}}}),
        ("stored_fields", ["ssn"]),
        ("fields", ["ssn"]),
        ("docvalue_fields", ["ssn"]),
        ("highlight", {"fields": {"ssn": {}}}),
        ("pit", {"id": "abc"}),
    ],
)
def test_mask_bypassing_body_features_are_refused(feature, value):
    # Each of these returns field values outside the _source mask (or, for
    # pit, carries its own index binding) — refused rather than filtered.
    with pytest.raises(ValueError, match=feature):
        _run(_conn(), {"index": "orders", feature: value})


def test_terms_lookup_reading_a_scoped_index_is_refused_even_nested():
    # A terms lookup fetches its value list from another index's document —
    # a sub-read the wrapped scope cannot reach. The structural walk finds
    # it at any nesting depth (here: inside a bool clause).
    payload = {
        "index": "customers",
        "query": {
            "bool": {
                "must": [
                    {
                        "terms": {
                            "customer_id": {
                                "index": "orders",
                                "id": "1",
                                "path": "customer_id",
                            }
                        }
                    }
                ]
            }
        },
    }
    with pytest.raises(ValueError, match="terms lookup"):
        _run(_conn(), payload)


def test_plain_terms_clause_is_not_mistaken_for_a_lookup():
    # {"terms": {"field": [values]}} is an ordinary clause — no sub-read.
    c = _conn()
    _run(c, {"index": "orders", "query": {"terms": {"status": ["a", "b"]}}})
    assert c._client.calls  # executed, not refused


def test_missing_index_is_refused():
    with pytest.raises(ValueError, match="index"):
        _run(_conn(), {"query": {"match_all": {}}})


def test_non_dict_payload_is_refused():
    with pytest.raises(ValueError, match="Query DSL"):
        _run(_conn(), [{"match_all": {}}])


def test_unparseable_string_payload_is_refused():
    with pytest.raises(ValueError, match="could not be parsed"):
        _run(_conn(), "SELECT * FROM orders")


def test_malformed_scope_entry_is_refused():
    # A scope that is not the shape apply_access_policy composes cannot be
    # enforced — refusing beats running the query without the policy.
    with pytest.raises(ValueError, match="fail closed"):
        _run(
            _conn(),
            {"index": "orders", "query": {"match_all": {}}},
            scopes={"orders": {"where": "tenant_id = 42"}},
        )
