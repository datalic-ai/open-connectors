"""execute_scoped() — run a search with policy-scoped index sources.

No live cluster: :meth:`execute` is stubbed on the instance to capture the
composed request, following the test style of the other query-dispatch
tests. The guarantees pinned here:

- the user's query is WRAPPED — ``bool.must`` carries the user query (or
  ``match_all`` when absent/empty), ``bool.filter`` carries the scope's row
  filter clauses — so the filter applies to everything the search touches;
- ``_source`` is FORCED to the scope's visible fields, overriding (never
  merging) any caller-provided ``_source`` — the denied field is never named;
- aggregations pass through and inherit the filtered query context;
- a multi-index target (comma list, list, wildcard, ``_all``) touching a
  scoped index is refused unless every matched name IS the single scoped
  target (fail closed);
- body features the mask cannot cover (script_fields, stored_fields, fields,
  docvalue_fields, runtime_mappings, pit, scroll) are refused, as is any
  unclassifiable body key;
- a nested sub-search reference (terms-lookup ``index`` key) naming a scoped
  index is refused even when the main target is unscoped;
- an unscoped target delegates to the plain execute path unchanged.
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_db_core import QueryResponse
from datalic_elasticsearch import ElasticsearchConnector


# Scope as apply_access_policy composes it: bool.filter clauses + the
# _source inclusion list ("ssn" is denied, so it is never named).
SCOPE = {
    "filter": [{"term": {"tenant_id": "t-42"}}],
    "source_includes": ["_id", "name", "email", "score"],
}

# Keyed by the LISTED name — Elasticsearch list_tables returns bare,
# unqualified index names.
SCOPES = {"orders": SCOPE}


def _conn(cap: dict) -> ElasticsearchConnector:
    c = ElasticsearchConnector({"host": "localhost"})

    async def _capture(query, max_rows=1000, **kwargs):
        cap["query"] = query
        cap["max_rows"] = max_rows
        return QueryResponse(
            columns=[], rows=[], row_count=0, database_type="elasticsearch"
        )

    c.execute = _capture
    return c


def _run(cap: dict, query, scopes=SCOPES, max_rows: int = 1000):
    return asyncio.run(
        _conn(cap).execute_scoped(query, scopes, max_rows=max_rows)
    )


# --- Wrap shape ---


def test_user_query_wrapped_in_bool_must_with_scope_filter():
    cap: dict = {}
    user = {"match": {"status": "done"}}
    _run(cap, {"index": "orders", "query": user, "size": 5})
    sent = cap["query"]
    assert sent["index"] == "orders"
    # Exact wrap shape: user query byte-for-byte inside bool.must, scope
    # filter clauses inside bool.filter.
    assert sent["query"] == {
        "bool": {
            "must": [{"match": {"status": "done"}}],
            "filter": [{"term": {"tenant_id": "t-42"}}],
        }
    }
    assert sent["size"] == 5


def test_empty_user_query_is_match_all_still_filtered():
    cap: dict = {}
    _run(cap, {"index": "orders"})
    assert cap["query"]["query"] == {
        "bool": {
            "must": [{"match_all": {}}],
            "filter": [{"term": {"tenant_id": "t-42"}}],
        }
    }


def test_explicit_empty_dict_query_is_match_all_still_filtered():
    cap: dict = {}
    _run(cap, {"index": "orders", "query": {}})
    assert cap["query"]["query"]["bool"]["must"] == [{"match_all": {}}]
    assert cap["query"]["query"]["bool"]["filter"] == SCOPE["filter"]


def test_all_scope_filters_land_in_bool_filter():
    cap: dict = {}
    scope = {
        "filter": [
            {"term": {"tenant_id": "t-42"}},
            {"range": {"score": {"gte": 10}}},
        ],
        "source_includes": ["name"],
    }
    _run(cap, {"index": "orders"}, scopes={"orders": scope})
    assert cap["query"]["query"]["bool"]["filter"] == scope["filter"]


# --- Column mask (_source forced) ---


def test_source_is_forced_to_visible_fields():
    cap: dict = {}
    _run(cap, {"index": "orders", "query": {"match_all": {}}})
    assert cap["query"]["_source"] == {
        "includes": ["_id", "name", "email", "score"]
    }
    assert "ssn" not in cap["query"]["_source"]["includes"]


def test_user_source_is_overridden_never_merged():
    cap: dict = {}
    _run(cap, {"index": "orders", "_source": ["ssn", "name"]})
    # The caller asked for the denied field; the scope's includes win
    # wholesale — no merge, no union.
    assert cap["query"]["_source"] == {
        "includes": ["_id", "name", "email", "score"]
    }


# --- Aggregations + passthrough ---


def test_aggregations_pass_through_under_the_filtered_context():
    cap: dict = {}
    aggs = {"by_status": {"terms": {"field": "status"}}}
    _run(cap, {"index": "orders", "aggs": aggs, "size": 0})
    sent = cap["query"]
    assert sent["aggs"] == aggs
    # The wrapped query is the search's query context, so the aggs run
    # over the row-filtered documents only.
    assert sent["query"]["bool"]["filter"] == SCOPE["filter"]


def test_sort_from_and_max_rows_are_forwarded():
    cap: dict = {}
    _run(
        cap,
        {"index": "orders", "sort": [{"score": "desc"}], "from": 10},
        max_rows=7,
    )
    assert cap["query"]["sort"] == [{"score": "desc"}]
    assert cap["query"]["from"] == 10
    assert cap["max_rows"] == 7


def test_json_string_payload_is_parsed_and_wrapped():
    cap: dict = {}
    _run(cap, '{"index": "orders", "query": {"match": {"name": "a"}}}')
    assert cap["query"]["query"]["bool"]["must"] == [{"match": {"name": "a"}}]


def test_caller_payload_dict_is_not_mutated():
    cap: dict = {}
    payload = {"index": "orders", "query": {"match_all": {}}}
    _run(cap, payload)
    assert payload == {"index": "orders", "query": {"match_all": {}}}


# --- Unscoped targets ---


def test_unscoped_target_runs_payload_unchanged():
    cap: dict = {}
    payload = {"index": "customers", "query": {"match": {"a": 1}}}
    _run(cap, payload)
    assert cap["query"] is payload
    assert "bool" not in cap["query"]["query"]


def test_wildcard_matching_no_scoped_index_delegates_unwrapped():
    cap: dict = {}
    _run(cap, {"index": "logs-*", "query": {"match_all": {}}})
    assert cap["query"]["index"] == "logs-*"


# --- Multi-index / wildcard refusals ---


def test_comma_list_touching_scoped_index_is_refused():
    with pytest.raises(ValueError, match="fail closed"):
        _run({}, {"index": "orders,customers", "query": {"match_all": {}}})


def test_list_target_touching_scoped_index_is_refused():
    with pytest.raises(ValueError, match="fail closed"):
        _run({}, {"index": ["orders", "customers"]})


def test_wildcard_matching_scoped_index_is_refused():
    with pytest.raises(ValueError, match="fail closed"):
        _run({}, {"index": "ord*", "query": {"match_all": {}}})


def test_all_meta_target_is_refused_when_any_index_is_scoped():
    with pytest.raises(ValueError, match="fail closed"):
        _run({}, {"index": "_all"})


def test_comma_list_of_only_the_scoped_target_is_wrapped():
    cap: dict = {}
    _run(cap, {"index": "orders,orders"})
    # Every matched name IS the single scoped target — allowed, wrapped.
    assert cap["query"]["index"] == "orders"
    assert cap["query"]["query"]["bool"]["filter"] == SCOPE["filter"]


# --- Body-feature refusals ---


@pytest.mark.parametrize(
    "key,value",
    [
        ("script_fields", {"x": {"script": {"source": "doc['ssn']"}}}),
        ("stored_fields", ["ssn"]),
        ("fields", ["ssn"]),
        ("docvalue_fields", ["ssn"]),
        ("runtime_mappings", {"x": {"type": "keyword"}}),
        ("pit", {"id": "abc"}),
        ("scroll", "1m"),
    ],
)
def test_mask_bypassing_body_features_are_refused(key, value):
    with pytest.raises(ValueError, match="fail closed"):
        _run({}, {"index": "orders", key: value})


def test_unclassifiable_body_key_is_refused():
    with pytest.raises(ValueError, match="unclassifiable"):
        _run({}, {"index": "orders", "collapse": {"field": "name"}})


def test_unclassifiable_payload_type_is_refused():
    with pytest.raises(ValueError, match="Query DSL"):
        _run({}, [{"match_all": {}}])
    with pytest.raises(ValueError, match="Query DSL"):
        _run({}, 42)


def test_unparseable_string_payload_is_refused():
    with pytest.raises(ValueError, match="could not be parsed"):
        _run({}, "SELECT * FROM orders")


def test_missing_index_is_refused():
    with pytest.raises(ValueError, match="must specify an index"):
        _run({}, {"query": {"match_all": {}}})


# --- Sub-search references ---


def test_terms_lookup_referencing_scoped_index_is_refused():
    body = {
        "index": "customers",
        "query": {
            "terms": {
                "customer_id": {
                    "index": "orders",
                    "id": "1",
                    "path": "customer_id",
                }
            }
        },
    }
    # Refused even though the MAIN target is unscoped — the sub-read of
    # the scoped index happens outside any wrapped query.
    with pytest.raises(ValueError, match="fail closed"):
        _run({}, body)


def test_nested_wildcard_subreference_to_scoped_index_is_refused():
    body = {
        "index": "customers",
        "query": {
            "terms": {
                "customer_id": {"index": "ord*", "id": "1", "path": "c"}
            }
        },
    }
    with pytest.raises(ValueError, match="fail closed"):
        _run({}, body)


def test_malformed_scope_shape_is_refused():
    with pytest.raises(ValueError, match="malformed scope"):
        _run({}, {"index": "orders"}, scopes={"orders": {"filter": "nope"}})
