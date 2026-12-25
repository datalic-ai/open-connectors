"""Read-only guard: write keys at any depth, write endpoints and unknown shapes are refused.

Symptom this protects against: a read-only connection whose query body
carries ``upsert_rows`` / ``patch_rows`` / ``deletes`` / ``delete_by_filter`` /
``copy_from_namespace`` (at the top or nested), targets the namespace write
endpoint, or walks the URL path out of its namespace.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_turbopuffer.read_guard import WRITE_KEYS, check_endpoint, validate_query

N = {"namespace": "products"}
R = {"rank_by": ["id", "asc"]}

BYPASS_ATTEMPTS = [{**N, **R, key: []} for key in sorted(WRITE_KEYS)] + [
    {**N, **R, "filters": ["And", [["price", "Gt", 0], {"deletes": ["p01"]}]]},
    {**N, **R, "include_attributes": [{"upsert_rows": [{"id": "x"}]}]},
    {**N, "aggregate_by": {"c": ["Count"], "x": {"delete_by_filter": ["id", "Eq", "p01"]}}},
    {**N, **R, "consistency": {"level": "strong", "patch_rows": [{"id": "p01"}]}},
    {**N, "rank_by": ["vector", "ANN", [0.1], {"copy_from_namespace": "other"}]},
    {**N, **R, "filters": ["price", "Exec", "x"]},
    {**N, "rank_by": ["name", "Rerank", "x"]},
    {**N, "aggregate_by": {"c": ["Delete"]}},
    {**N, **R, "mode": "upsert"},
    {**N, **R, "queries": [{"rank_by": ["id", "asc"]}]},
]

MALFORMED = [
    {"namespace": "../other", **R},
    {"namespace": "a/b", **R},
    {**R},
    {**N},
    {**N, "rank_by": ["vector", "ANN", ["x"]]},
    {**N, "rank_by": ["name", "BM25"]},
    {**N, **R, "filters": ["price", "Gt"]},
    {**N, **R, "filters": ["And", []]},
    {**N, "aggregate_by": {"c": ["Count"]}, "group_by": "brand"},
    {**N, **R, "group_by": ["brand"]},
    "nope",
]

LEGITIMATE = [
    {**N, **R, "top_k": 5},
    {**N, "rank_by": ["vector", "ANN", [0.1, 0.2]], "top_k": 3,
     "filters": ["And", [["in_stock", "Eq", True], ["price", "Lt", 400]]],
     "include_attributes": ["name", "price"]},
    {**N, "rank_by": ["name", "BM25", "tent"], "top_k": 5},
    {**N, "rank_by": ["Sum", [["name", "BM25", "tent"], ["description", "BM25", "tent"]]]},
    {**N, "aggregate_by": {"count": ["Count"], "total": ["Sum", "price"]},
     "group_by": ["category"], "top_k": 20, "filters": ["Not", ["brand", "In", ["A"]]]},
    {**N, **R, "consistency": {"level": "eventual"}},
    '{"namespace": "articles", "rank_by": ["views", "desc"]}',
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
    assert validate_query(query).namespace in ("products", "articles")


@pytest.mark.parametrize("method,path", [
    ("POST", "/v2/namespaces/products"),
    ("POST", "/v1/namespaces/products"),
    ("DELETE", "/v2/namespaces/products"),
    ("POST", "/v1/namespaces/products/schema"),
    ("GET", "/v1/namespaces/products/hint_cache_warm"),
    ("POST", "/v2/namespaces/products/query/../../products"),
    ("GET", "/v2/namespaces/products/query"),
    ("POST", "/v1/namespaces/products/query"),
    ("GET", "/v1/namespaces/products/export"),
])
def test_write_and_other_endpoints_are_refused(method, path):
    with pytest.raises(ReadOnlyViolationError):
        check_endpoint(method, path)


@pytest.mark.parametrize("method,path", [
    ("GET", "/v1/namespaces"), ("GET", "/v1/namespaces/products/schema"),
    ("GET", "/v1/namespaces/products/metadata"), ("POST", "/v2/namespaces/products/query"),
])
def test_read_endpoints_pass(method, path):
    check_endpoint(method, path)
