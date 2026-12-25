"""Read-only guard: table mutations, free SQL and non-predicate `where` text are refused.

Symptom this protects against: a read-only connection whose query object
names a mutation (add / delete / merge_insert / drop_table / restore ...),
reaches the connection's free-SQL entry point, or hides a statement, a
subquery or a GROUP BY / LIMIT inside the `where` predicate.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_lancedb.read_guard import WRITE_OPS, check_where, validate_query

T = {"table": "products"}

BYPASS_ATTEMPTS = [{"op": op, **T} for op in sorted(WRITE_OPS)] + [
    {"op": "scan", **T, "where": "1=1; DROP TABLE products"},
    {"op": "scan", **T, "where": "id IN (SELECT id FROM other)"},
    {"op": "scan", **T, "where": "price > 1 UNION SELECT * FROM other"},
    {"op": "scan", **T, "where": "price > 1 GROUP BY brand"},
    {"op": "scan", **T, "where": "price > 1 LIMIT 1"},
    {"op": "count", **T, "where": "EXISTS (SELECT 1)"},
    {"op": "scan", **T, "where": "x = 'a;b'"},
    {"op": "scan", **T, "where": "price >"},
    {"op": "scan", **T, "data": [{"id": "x"}]},
    {"op": "scan", **T, "mode": "overwrite"},
    {"op": "search", **T, "vector": [0.1], "values": {"price": 0}},
    {"op": "count", **T, "limit": 5},
]

MALFORMED = [
    {"op": "scan", "table": "../other"},
    {"op": "scan", "table": "a/b"},
    {"op": "scan"},
    {"op": "teleport", **T},
    {"op": "search", **T},
    {"op": "fts", **T},
    {"op": "scan", **T, "select": "id"},
    {"op": "scan", **T, "select": ["id; drop"]},
    {"op": "search", **T, "vector": [1.0], "metric": "manhattan"},
    {"op": "scan", **T, "where": ""},
    "nope",
]

LEGITIMATE = [
    {"op": "scan", **T},
    {"op": "scan", **T, "where": "price < 200 AND brand = 'Ridgeline'", "select": ["id", "name"],
     "limit": 5, "offset": 5},
    {"op": "count", **T, "where": "array_has(tags, 'down') OR rating IS NULL"},
    {"op": "search", **T, "vector": [0.1, 0.2], "column": "vector", "metric": "cosine",
     "where": "in_stock = TRUE", "limit": 3, "nprobes": 20, "refine_factor": 5},
    {"op": "fts", **T, "text": "waterproof boot", "limit": 5},
    '{"op": "scan", "table": "products", "where": "category IN (\'tents\', \'packs\')"}',
]


@pytest.mark.parametrize("query", BYPASS_ATTEMPTS)
def test_bypass_attempts_are_refused(query):
    with pytest.raises(ReadOnlyViolationError):
        validate_query(query)


@pytest.mark.parametrize("query", MALFORMED)
def test_malformed_requests_raise(query):
    with pytest.raises((ValueError, ReadOnlyViolationError)):
        validate_query(query)


@pytest.mark.parametrize("query", LEGITIMATE)
def test_reads_pass(query):
    assert validate_query(query).table == "products"


def test_default_op_is_scan():
    assert validate_query({"table": "products"}).op == "scan"


def test_where_accepts_plain_predicates():
    assert check_where("price BETWEEN 10 AND 20 AND NOT in_stock") 
