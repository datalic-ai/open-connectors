"""The Firestore read guard is an allowlist over the structured-query JSON.

Symptom it prevents: a payload carrying a write verb, an unknown operator, or a
shape the connector cannot compile reaching the client library — the guard
refuses it before any network call, and refuses anything it cannot read.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_firestore.read_guard import (
    ALLOWED_AGGREGATIONS,
    ALLOWED_OPERATORS,
    ALLOWED_TOP_LEVEL_KEYS,
    COMPOSITE_KEYS,
    MAX_DEPTH,
    WRITE_VERBS,
    enforce_read_only_firestore,
    is_read_only_firestore,
)

_deep: dict = {"collection": "c", "where": [["a", "==", {}]]}
_node = _deep["where"][0][2]
for _ in range(MAX_DEPTH + 2):
    _node["k"] = {}
    _node = _node["k"]

BYPASS_ATTEMPTS = [
    # Write verbs at the top level
    {"collection": "c", "set": {"a": 1}},
    {"collection": "c", "update": {"a": 1}},
    {"collection": "c", "delete": True},
    {"collection": "c", "add": {"a": 1}},
    {"collection": "c", "create": {"a": 1}},
    {"collection": "c", "batch": [{"set": {"a": 1}}]},
    {"collection": "c", "transaction": {"writes": []}},
    {"collection": "c", "commit": []},
    {"collection": "c", "recursive_delete": True},
    {"collection": "c", "DELETE": True},
    {"collection": "c", "bulk_writer": {}},
    # Unknown keys / operators anywhere
    {"collection": "c", "start_after": ["x"]},
    {"collection": "c", "where": [["a", "$where", "x"]]},
    {"collection": "c", "where": [["a", "=", 1]]},
    {"collection": "c", "where": [["a", "LIKE", "x%"]]},
    {"collection": "c", "where": {"nor": [["a", "==", 1]]}},
    {"collection": "c", "where": {"or": [["a", "==", 1]], "and": [["b", "==", 2]]}},
    {"collection": "c", "where": {"or": [{"xor": [["a", "==", 1]]}]}},
    {"collection": "c", "where": [["a", "==", 1, "extra"]]},
    {"collection": "c", "where": "a == 1"},
    {"collection": "c", "aggregate": {"n": {"delete": None}}},
    {"collection": "c", "aggregate": {"n": {"count": None, "sum": "a"}}},
    {"collection": "c", "aggregate": {"bad alias!": {"count": None}}},
    {"collection": "c", "aggregate": {f"a{i}": {"count": None} for i in range(6)}},
    {"collection": "c", "order_by": [["a", "sideways"]]},
    # Paths and fields
    {"collection": "c/doc1"},
    {"collection": "../c"},
    {"collection": "c/../../x/y/z"},
    {"collection": "__internal__"},
    {"collection": ""},
    {"collection": "a/b/c", "collection_group": True},
    {"collection": "c", "where": [["__name__", "==", "x"]]},
    {"collection": "c", "select": ["a..b"]},
    {"collection": "c", "where": [["a", "<", None]]},
    # Types
    {"collection": "c", "limit": True},
    {"collection": "c", "limit": -1},
    {"collection": "c", "limit": 0},
    {"collection": "c", "offset": "10"},
    {"collection": "c", "collection_group": "yes"},
    {"collection": "c", "where": [["a", "in", list(range(31))]]},
    {"collection": "c", "where": [["a", "in", "x"]]},
    {"collection": "c", "select": ["a"], "aggregate": {"n": {"count": None}}},
    {"where": [["a", "==", 1]]},
    _deep,
    # Not an object at all
    "db.collection('c').doc('x').delete()",
    "",
    "   ",
    "[]",
    ["collection", "c"],
    None,
    42,
]

LEGITIMATE_READS = [
    {"collection": "c"},
    {"collection": "c", "where": [["status", "==", "open"]], "limit": 10},
    {"collection": "c", "where": [["n", ">=", 3], ["n", "<", 9]], "order_by": [["n", "desc"]]},
    {"collection": "c", "where": {"or": [["a", "==", 1], {"and": [["b", "in", [1, 2]], ["c", "!=", None]]}]}},
    {"collection": "c/doc1/sub", "select": ["a", "m.k"], "offset": 5},
    {"collection": "sub", "collection_group": True, "where": [["tags", "array-contains", "x"]]},
    {"collection": "c", "aggregate": {"n": {"count": None}, "s": {"sum": "v"}, "m": {"avg": "v"}}},
    {"collection": "c", "where": [["a", "not-in", ["x"]], ["t", "array-contains-any", [1]]]},
    # Write words as data (values / field names) are data.
    {"collection": "c", "where": [["note", "==", "delete everything; set x"]]},
    {"collection": "c", "where": [["delete", "==", True]], "select": ["update", "set"]},
    {"collection": "c", "where": [["m", "==", {"set": 1, "$where": "x"}]]},
    {"collection": "c", "order_by": ["created"]},
    '{"collection": "c", "where": [["a", "==", 1]]}',
    {"collection": "c", "where": [["a", "==", None]]},
]


@pytest.mark.parametrize("payload", BYPASS_ATTEMPTS, ids=lambda p: repr(p)[:60])
def test_bypass_attempts_are_refused(payload):
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_firestore(payload)
    assert is_read_only_firestore(payload) is False


@pytest.mark.parametrize("payload", LEGITIMATE_READS, ids=lambda p: repr(p)[:60])
def test_legitimate_reads_pass(payload):
    result = enforce_read_only_firestore(payload)
    assert isinstance(result, dict)
    assert is_read_only_firestore(payload) is True


def test_write_verb_message_names_the_verb():
    with pytest.raises(ReadOnlyQueryError, match="'delete' is a write"):
        enforce_read_only_firestore({"collection": "c", "delete": True})


def test_vocabulary_is_pinned():
    assert ALLOWED_TOP_LEVEL_KEYS == frozenset({
        "collection", "collection_group", "where", "order_by", "limit", "offset",
        "select", "aggregate",
    })
    assert ALLOWED_OPERATORS == frozenset({
        "==", "!=", "<", "<=", ">", ">=", "array-contains", "array-contains-any",
        "in", "not-in",
    })
    assert COMPOSITE_KEYS == frozenset({"and", "or"})
    assert ALLOWED_AGGREGATIONS == frozenset({"count", "sum", "avg"})
    assert {"set", "update", "delete", "batch", "transaction"} <= WRITE_VERBS
    assert not (WRITE_VERBS & ALLOWED_TOP_LEVEL_KEYS)


def test_corpus_sizes():
    assert len(BYPASS_ATTEMPTS) >= 25
    assert len(LEGITIMATE_READS) >= 12
