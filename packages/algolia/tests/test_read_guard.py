"""Read-only guard: every write / analytics shape is refused, reads pass.

Symptom this protects against: a read-only connection whose query object
names a write operation, carries an unknown parameter, switches analytics on
(polluting the customer's search analytics), or walks the URL path out of
the index via its name.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_algolia.read_guard import check_endpoint, validate_query

BYPASS_ATTEMPTS = [
    {"op": "saveObjects", "index": "products", "objects": [{"objectID": "x"}]},
    {"op": "partialUpdateObject", "index": "products", "objectID": "p01"},
    {"op": "deleteBy", "index": "products", "filters": "price > 0"},
    {"op": "clearObjects", "index": "products"},
    {"op": "batch", "index": "products", "requests": []},
    {"op": "setSettings", "index": "products", "attributesForFaceting": ["*"]},
    {"op": "operationIndex", "index": "products", "operation": "move"},
    {"op": "deleteIndex", "index": "products"},
    {"op": "addApiKey", "index": "products"},
    {"op": "saveRule", "index": "products"},
    {"index": "products", "query": "", "requests": [{"action": "deleteObject"}]},
    {"index": "products", "query": "", "attributesForFaceting": ["*"]},
    {"index": "products", "query": "", "customRanking": ["desc(price)"]},
    {"index": "products", "query": "", "replicas": ["x"]},
    {"index": "products", "query": "", "analytics": True},
    {"index": "products", "query": "", "clickAnalytics": True},
    {"index": "products", "query": "", "enableABTest": True},
    {"op": "browse", "index": "products", "objects": []},
    {"op": "facet_search", "index": "products", "facetName": "brand", "objectID": "p01"},
]

MALFORMED = [
    {"index": "../keys", "query": ""},
    {"index": "products/batch", "query": ""},
    {"index": "", "query": ""},
    {"query": "tent"},
    {"op": "multipleQueries", "index": "products"},
    {"op": "facet_search", "index": "products", "facetName": "../x"},
    "not json",
]

LEGITIMATE = [
    {"index": "products", "query": "tent"},
    {"index": "products", "query": "", "filters": "price < 200 AND brand:Ridgeline",
     "facets": ["brand"], "hitsPerPage": 0},
    {"index": "products", "query": "", "analytics": False, "page": 2},
    {"op": "browse", "index": "products", "filters": "in_stock:true", "cursor": "abc"},
    {"op": "facet_search", "index": "products", "facetName": "brand", "facetQuery": "rid"},
    '{"index": "articles", "query": "stove"}',
]


@pytest.mark.parametrize("query", BYPASS_ATTEMPTS)
def test_write_and_analytics_shapes_are_refused(query):
    with pytest.raises(ReadOnlyViolationError):
        validate_query(query)


@pytest.mark.parametrize("query", MALFORMED)
def test_malformed_requests_raise(query):
    with pytest.raises((ValueError, ReadOnlyViolationError)):
        validate_query(query)


@pytest.mark.parametrize("query", LEGITIMATE)
def test_reads_pass(query):
    assert validate_query(query).index in ("products", "articles")


@pytest.mark.parametrize("method,path", [
    ("POST", "/1/indexes/products"),
    ("PUT", "/1/indexes/products/p01"),
    ("POST", "/1/indexes/products/p01/partial"),
    ("DELETE", "/1/indexes/products/p01"),
    ("POST", "/1/indexes/products/batch"),
    ("POST", "/1/indexes/*/batch"),
    ("POST", "/1/indexes/products/deleteByQuery"),
    ("POST", "/1/indexes/products/clear"),
    ("PUT", "/1/indexes/products/settings"),
    ("POST", "/1/indexes/products/operation"),
    ("DELETE", "/1/indexes/products"),
    ("POST", "/1/indexes/products/synonyms/batch"),
    ("POST", "/1/indexes/products/rules/batch"),
    ("POST", "/1/keys"),
    ("GET", "/1/keys"),
    ("GET", "/1/logs"),
    ("POST", "/1/indexes/products/query/../batch"),
    ("POST", "/1/indexes/products/%2e%2e/batch"),
    ("GET", "/1/indexes/products/p01"),
])
def test_write_and_admin_endpoints_are_refused(method, path):
    with pytest.raises(ReadOnlyViolationError):
        check_endpoint(method, path)


@pytest.mark.parametrize("method,path", [
    ("GET", "/1/indexes"), ("GET", "/1/indexes/products/settings"),
    ("POST", "/1/indexes/products/query"), ("POST", "/1/indexes/products/browse"),
    ("POST", "/1/indexes/products/facets/brand/query"),
])
def test_read_endpoints_pass(method, path):
    check_endpoint(method, path)
