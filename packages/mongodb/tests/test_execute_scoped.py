"""execute_scoped() — run a payload with policy-scoped collection sources.

No live DB: the aggregation path (``_execute_aggregation``) is stubbed to
capture the pipeline it is handed, following the test style of the other
query-dispatch tests. The guarantees pinned here:

- the scope pipeline (row-filter ``$match`` + column-mask ``$project``) is
  PREPENDED to the user's stages, so masking/filtering happens before any
  user stage runs and a denied field cannot appear;
- a find-shaped payload is converted to an aggregation with the scope
  stages first;
- an empty user pipeline still runs the scope pipeline (empty-but-valid is
  not dropped);
- a scoped collection referenced outside the main target ($lookup,
  $unionWith, $graphLookup, $out, $merge) is refused — sub-pipeline reads
  cannot be scoped, so running them would leak (fail closed);
- an unclassifiable payload shape is refused (fail closed).
"""

from __future__ import annotations

import asyncio

import pytest

from datalic_mongodb.connector import MongoDBConnector


# Scope pipeline as apply_access_policy composes it: optional $match row
# filter, then an inclusion $project column mask ("ssn" is denied).
SCOPE = [
    {"$match": {"tenant_id": 42}},
    {"$project": {"name": 1, "email": 1, "score": 1, "_id": 0}},
]

# Keyed by the LISTED name — MongoDB's list_tables returns the qualified
# <database>.<collection> form.
SCOPES = {"analytics.orders": SCOPE}


def _conn(cap: dict) -> MongoDBConnector:
    c = MongoDBConnector.__new__(MongoDBConnector)

    async def _capture(pipeline, max_rows, collection, **kwargs):
        cap["pipeline"] = pipeline
        cap["max_rows"] = max_rows
        cap["collection"] = collection
        return []

    c._execute_aggregation = _capture
    return c


def _run(cap: dict, query, scopes=SCOPES, max_rows: int = 1000):
    return asyncio.run(_conn(cap).execute_scoped(query, scopes, max_rows=max_rows))


# --- Scope prepend (aggregation shape) ---


def test_scope_stages_precede_user_pipeline_and_mask_denied_field():
    cap: dict = {}
    user = [
        {"$match": {"status": "done"}},
        {"$group": {"_id": "$name", "n": {"$sum": 1}}},
    ]
    _run(cap, {"collection": "orders", "pipeline": user})
    # Scope first, user stages after, byte-for-byte unchanged.
    assert cap["pipeline"] == SCOPE + user
    assert cap["collection"] == "orders"
    # The denied field never appears in the mask the pipeline starts with.
    mask = cap["pipeline"][1]["$project"]
    assert "ssn" not in mask


def test_row_filter_scope_stage_precedes_user_stages():
    cap: dict = {}
    user = [{"$group": {"_id": "$name", "total": {"$sum": "$score"}}}]
    _run(cap, {"collection": "orders", "pipeline": user})
    # The row filter is the very first stage — it applies before any
    # user aggregation can see unfiltered rows.
    assert cap["pipeline"][0] == {"$match": {"tenant_id": 42}}
    assert cap["pipeline"][-1] == user[0]


def test_empty_user_pipeline_still_runs_scope_pipeline():
    cap: dict = {}
    resp = _run(cap, {"collection": "orders", "pipeline": []})
    # Empty-but-valid is not dropped: the scope pipeline alone runs.
    assert cap["pipeline"] == SCOPE
    assert resp.row_count == 0


def test_bare_collection_name_scope_key_also_matches():
    cap: dict = {}
    _run(cap, {"collection": "orders", "pipeline": []}, scopes={"orders": SCOPE})
    assert cap["pipeline"] == SCOPE


def test_max_rows_is_forwarded():
    cap: dict = {}
    _run(cap, {"collection": "orders", "pipeline": []}, max_rows=7)
    assert cap["max_rows"] == 7


def test_unscoped_target_runs_payload_unchanged():
    cap: dict = {}
    user = [{"$match": {"status": "done"}}]
    _run(cap, {"collection": "customers", "pipeline": user})
    assert cap["pipeline"] == user
    assert cap["collection"] == "customers"


# --- Find-shaped payloads ---


def test_find_shape_converts_with_scope_stages_first():
    cap: dict = {}
    _run(cap, {
        "collection": "orders",
        "filter": {"status": "active"},
        "sort": {"score": -1},
        "limit": 5,
        "projection": {"name": 1},
    })
    assert cap["pipeline"] == SCOPE + [
        {"$match": {"status": "active"}},
        {"$sort": {"score": -1}},
        {"$limit": 5},
        {"$project": {"name": 1}},
    ]


def test_find_shape_without_filter_key_treats_document_as_filter():
    cap: dict = {}
    _run(cap, {"collection": "orders", "status": "active"})
    assert cap["pipeline"] == SCOPE + [{"$match": {"status": "active"}}]


def test_find_shape_where_clause_is_blocked():
    with pytest.raises(ValueError, match=r"\$where"):
        _run({}, {"collection": "orders", "$where": "this.a > 1"})


def test_string_encoded_payload_is_parsed():
    cap: dict = {}
    _run(cap, '{"collection": "orders", "pipeline": []}')
    assert cap["pipeline"] == SCOPE


# --- Fail-closed refusals: scoped collection outside the main target ---


def test_lookup_from_scoped_collection_refuses():
    user = [{"$lookup": {
        "from": "orders", "localField": "order_id",
        "foreignField": "_id", "as": "o",
    }}]
    with pytest.raises(ValueError, match="orders"):
        _run({}, {"collection": "customers", "pipeline": user})


def test_lookup_from_scoped_collection_refuses_even_on_scoped_target():
    # Self-join: the $lookup would read the RAW collection, not the
    # scoped source — refused even though the main target is scoped.
    user = [{"$lookup": {
        "from": "orders", "localField": "parent_id",
        "foreignField": "_id", "as": "parent",
    }}]
    with pytest.raises(ValueError, match="orders"):
        _run({}, {"collection": "orders", "pipeline": user})


def test_unionwith_string_form_refuses():
    with pytest.raises(ValueError, match="orders"):
        _run({}, {"collection": "customers", "pipeline": [{"$unionWith": "orders"}]})


def test_unionwith_document_form_refuses():
    user = [{"$unionWith": {"coll": "orders", "pipeline": [{"$match": {}}]}}]
    with pytest.raises(ValueError, match="orders"):
        _run({}, {"collection": "customers", "pipeline": user})


def test_graphlookup_from_scoped_collection_refuses():
    user = [{"$graphLookup": {
        "from": "orders", "startWith": "$order_id",
        "connectFromField": "order_id", "connectToField": "_id", "as": "chain",
    }}]
    with pytest.raises(ValueError, match="orders"):
        _run({}, {"collection": "customers", "pipeline": user})


def test_merge_into_scoped_collection_refuses():
    user = [{"$merge": {"into": "orders"}}]
    with pytest.raises(ValueError, match="orders"):
        _run({}, {"collection": "customers", "pipeline": user})


def test_out_to_scoped_collection_refuses():
    with pytest.raises(ValueError, match="orders"):
        _run({}, {"collection": "customers", "pipeline": [{"$out": "orders"}]})


def test_lookup_nested_inside_facet_refuses():
    # The structural walk descends into nested pipelines — a scoped
    # sub-read cannot hide inside $facet.
    user = [{"$facet": {"branch": [
        {"$lookup": {"from": "orders", "localField": "x",
                     "foreignField": "y", "as": "z"}},
    ]}}]
    with pytest.raises(ValueError, match="orders"):
        _run({}, {"collection": "customers", "pipeline": user})


def test_lookup_qualified_name_refuses():
    user = [{"$lookup": {"from": {"db": "analytics", "coll": "orders"},
                         "pipeline": [], "as": "o"}}]
    with pytest.raises(ValueError, match="orders"):
        _run({}, {"collection": "customers", "pipeline": user})


def test_lookup_from_unscoped_collection_is_allowed():
    cap: dict = {}
    user = [{"$lookup": {"from": "products", "localField": "sku",
                         "foreignField": "sku", "as": "p"}}]
    _run(cap, {"collection": "customers", "pipeline": user})
    assert cap["pipeline"] == user


# --- Fail-closed refusals: unclassifiable shapes ---


def test_bare_pipeline_list_refuses():
    with pytest.raises(ValueError, match="collection"):
        _run({}, [{"$match": {"tenant_id": 42}}])


def test_missing_collection_refuses():
    with pytest.raises(ValueError, match="collection"):
        _run({}, {"pipeline": []})


def test_non_list_pipeline_refuses():
    with pytest.raises(ValueError, match="pipeline"):
        _run({}, {"collection": "orders", "pipeline": {"$match": {}}})


def test_unclassifiable_payload_shape_refuses():
    with pytest.raises(ValueError):
        _run({}, 42)


def test_unparseable_string_payload_refuses():
    with pytest.raises(ValueError, match="parsed"):
        _run({}, "db.orders.find(")
