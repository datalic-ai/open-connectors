"""CouchDB read guard: an allowlist over Mango and view request documents.

Every key, view parameter and selector operator must be on a reviewed
read list; unknown means refused. These corpora pin that contract.
"""

from __future__ import annotations

import json

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_couchdb.read_guard import (
    MANGO_KEYS,
    MAX_DEPTH,
    SELECTOR_OPERATORS,
    VIEW_KEYS,
    VIEW_PARAMS,
    enforce_read_only_mango,
    enforce_read_only_selector,
    is_read_only_mango,
)

DB = "items"


def _deep_selector(depth: int) -> dict:
    node: dict = {"a": 1}
    for _ in range(depth):
        node = {"$and": [node]}
    return node


BYPASS_ATTEMPTS = [
    # Not a request document at all
    None,
    42,
    [],
    ["selector"],
    "",
    "   ",
    "not json",
    '{"database": "items", "selector": {}',  # truncated JSON
    # Write-shaped bodies for other endpoints
    {"database": DB, "docs": [{"_id": "x"}]},
    {"database": DB, "new_edits": False, "docs": []},
    {"database": DB, "_deleted": True, "_id": "x"},
    {"database": DB, "selector": {}, "docs": [{"a": 1}]},
    {"database": DB, "index": {"fields": ["a"]}, "name": "i"},
    {"database": DB, "selector": {}, "update_seq": True},
    # System and invalid databases
    {"database": "_users", "selector": {}},
    {"database": "_replicator", "selector": {}},
    {"database": "_global_changes", "selector": {}},
    {"database": "Items", "selector": {}},
    {"database": "../_users", "selector": {}},
    {"database": "", "selector": {}},
    {"selector": {}},
    {"database": 5, "selector": {}},
    # Unknown / unreviewed selector operators, at any depth
    {"database": DB, "selector": {"$where": "function(){return true}"}},
    {"database": DB, "selector": {"a": {"$function": "x"}}},
    {"database": DB, "selector": {"$and": [{"a": 1}, {"b": {"$expr": 1}}]}},
    {"database": DB, "selector": {"$or": [{"$nor": [{"c": {"$text": "x"}}]}]}},
    {"database": DB, "selector": {"a": {"$elemMatch": {"$merge": 1}}}},
    {"database": DB, "selector": {"$and": {"a": 1}}},  # wrong shape
    {"database": DB, "selector": {"$not": [1]}},
    {"database": DB, "selector": _deep_selector(MAX_DEPTH + 5)},
    {"database": DB, "selector": "everything"},
    # Mixed shapes and malformed fields
    {"database": DB, "selector": {}, "view": "d/v"},
    {"database": DB},
    {"database": DB, "selector": {}, "fields": "a"},
    {"database": DB, "selector": {}, "sort": [{"a": "sideways"}]},
    {"database": DB, "selector": {}, "limit": -1},
    {"database": DB, "selector": {}, "limit": True},
    {"database": DB, "selector": {}, "stable": "yes"},
    # View reads with unreviewed params or bad references
    {"database": DB, "view": "d/v", "params": {"attachments": True}},
    {"database": DB, "view": "d/v", "params": {"callback": "x"}},
    {"database": DB, "view": "d", "params": {}},
    {"database": DB, "view": "d/v/x", "params": {}},
    {"database": DB, "view": "../x/v", "params": {}},
    {"database": DB, "view": "d/v", "params": {"update": "now"}},
    {"database": DB, "view": "d/v", "params": []},
    {"database": DB, "view": "d/v", "extra": 1},
    # Non-JSON values smuggled in
    {"database": DB, "selector": {"a": {1, 2}}},
    {"database": DB, "selector": {"a": float("nan")}},
]

LEGITIMATE_READS = [
    {"database": DB, "selector": {}},
    {"database": DB, "selector": {"status": "open"}},
    {"database": DB, "selector": {"n": {"$gt": 5, "$lte": 10}}, "fields": ["n", "status"],
     "sort": [{"n": "desc"}], "limit": 20, "skip": 5},
    {"database": DB, "selector": {"$or": [{"a": 1}, {"b": {"$in": [1, 2]}}]}},
    {"database": DB, "selector": {"tags": {"$elemMatch": {"$eq": "x"}}}},
    {"database": DB, "selector": {"$not": {"a": {"$exists": False}}}},
    {"database": DB, "selector": {"name": {"$regex": "^a"}}, "use_index": ["ddoc", "idx"]},
    {"database": DB, "selector": {"addr.city": {"$beginsWith": "S"}}, "bookmark": "g1AAAA",
     "execution_stats": True, "r": 1, "conflicts": False, "stable": True, "update": False},
    # Write words as field names or values are data
    {"database": DB, "selector": {"delete": True, "update": "$where", "docs": 1}},
    {"database": DB, "selector": {"_deleted": {"$exists": False}}},
    {"database": "my_db-2$(x)+/sub", "selector": {}},
    {"database": DB, "view": "stats/by_status", "params": {"group_level": 1, "reduce": True}},
    {"database": DB, "view": "_design/stats/by_status",
     "params": {"startkey": ["a"], "endkey": ["a", {}], "include_docs": False, "limit": 3}},
    {"database": DB, "view": "stats/by_status", "params": {"keys": ["a", "b"], "update": "lazy"}},
    json.dumps({"database": DB, "selector": {"a": 1}}),
]


@pytest.mark.parametrize("query", BYPASS_ATTEMPTS, ids=lambda q: repr(q)[:60])
def test_bypass_attempt_is_refused(query):
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_mango(query)
    assert is_read_only_mango(query) is False


@pytest.mark.parametrize("query", LEGITIMATE_READS, ids=lambda q: repr(q)[:60])
def test_legitimate_read_is_accepted(query):
    assert isinstance(enforce_read_only_mango(query), dict)
    assert is_read_only_mango(query) is True


def test_guard_error_is_a_value_error():
    """Callers that caught ValueError from older guards keep working."""
    with pytest.raises(ValueError):
        enforce_read_only_mango({"database": DB, "selector": {"$where": "x"}})


def test_refusal_names_the_operator_and_path():
    with pytest.raises(ReadOnlyQueryError, match=r"\$where.*\$\.selector\.\$and\[1\]"):
        enforce_read_only_mango({"database": DB, "selector": {"$and": [{"a": 1}, {"$where": "x"}]}})


def test_bare_selector_guard():
    assert enforce_read_only_selector({"a": {"$gt": 1}}) == {"a": {"$gt": 1}}
    for bad in ({"$where": "x"}, [], "a", {"a": {"$expr": 1}}):
        with pytest.raises(ReadOnlyQueryError):
            enforce_read_only_selector(bad)


def test_vocabulary_is_pinned():
    """A widened allowlist must be a reviewed, deliberate change."""
    assert MANGO_KEYS == frozenset({
        "database", "selector", "fields", "sort", "limit", "skip", "use_index",
        "bookmark", "execution_stats", "r", "conflicts", "stable", "update",
    })
    assert VIEW_KEYS == frozenset({"database", "view", "params"})
    assert "attachments" not in VIEW_PARAMS
    assert SELECTOR_OPERATORS == frozenset({
        "$and", "$or", "$nor", "$not", "$eq", "$ne", "$lt", "$lte", "$gt", "$gte",
        "$exists", "$type", "$in", "$nin", "$size", "$mod", "$regex", "$all",
        "$elemMatch", "$allMatch", "$keyMapMatch", "$beginsWith",
    })
    assert MAX_DEPTH == 32
