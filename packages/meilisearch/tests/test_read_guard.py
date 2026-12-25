"""Read-only guard: every write / admin shape is refused, reads pass.

Symptom this protects against: a read-only connection whose query object
could name a write operation, smuggle an unknown parameter, or put a path
into the index uid (``../keys``) and so reach a write or admin endpoint.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_meilisearch.read_guard import check_endpoint, validate_query

BYPASS_ATTEMPTS = [
    {"op": "add_documents", "index": "products", "documents": [{"id": 1}]},
    {"op": "delete_documents", "index": "products", "filter": "price > 0"},
    {"op": "delete_all_documents", "index": "products"},
    {"op": "delete_index", "index": "products"},
    {"op": "update_settings", "index": "products", "filterableAttributes": ["*"]},
    {"op": "swap_indexes", "index": "products"},
    {"op": "create_key", "index": "products"},
    {"op": "edit_documents_by_function", "index": "products", "function": "doc.price = 0"},
    {"index": "products", "q": "", "documents": [{"id": "x"}]},
    {"index": "products", "q": "", "settings": {"rankingRules": []}},
    {"index": "products", "q": "", "function": "doc.price = 0"},
    {"index": "products", "q": "", "primaryKey": "id"},
    {"index": "products", "q": "", "hybrid": {"embedder": "default", "semanticRatio": 1,
                                                  "source": "rest"}},
    {"op": "documents", "index": "products", "context": {"x": 1}},
    {"op": "facet_search", "index": "products", "facetName": "brand", "documents": []},
]

MALFORMED = [
    {"index": "../keys", "q": ""},
    {"index": "products/documents", "q": ""},
    {"index": "products?x=1", "q": ""},
    {"index": "", "q": ""},
    {"q": "tent"},
    {"op": "drop_everything", "index": "products"},
    {"op": "facet_search", "index": "products"},
    "not json",
    ["index", "products"],
]

LEGITIMATE = [
    {"index": "products", "q": "tent"},
    {"index": "products", "q": "", "filter": "price < 200 AND brand = \"Ridgeline\"",
     "facets": ["brand"], "limit": 0},
    {"index": "products", "q": "", "sort": ["price:desc"], "limit": 5, "offset": 5},
    {"index": "products", "q": "", "vector": [0.1, 0.2],
     "hybrid": {"embedder": "default", "semanticRatio": 1.0}},
    {"op": "facet_search", "index": "products", "facetName": "brand", "facetQuery": "rid"},
    {"op": "documents", "index": "articles", "filter": "topic = care", "limit": 3},
    '{"index": "products", "q": "boot"}',
]


@pytest.mark.parametrize("query", BYPASS_ATTEMPTS)
def test_write_shapes_are_refused(query):
    with pytest.raises(ReadOnlyViolationError):
        validate_query(query)


@pytest.mark.parametrize("query", MALFORMED)
def test_malformed_requests_raise(query):
    with pytest.raises((ValueError, ReadOnlyViolationError)):
        validate_query(query)


@pytest.mark.parametrize("query", LEGITIMATE)
def test_reads_pass(query):
    req = validate_query(query)
    assert req.index in ("products", "articles")


def test_guard_does_not_mutate_the_callers_dict():
    q = {"index": "products", "q": "tent"}
    validate_query(q)
    assert q == {"index": "products", "q": "tent"}


@pytest.mark.parametrize("method,path", [
    ("POST", "/indexes/products/documents"),
    ("PUT", "/indexes/products/documents"),
    ("DELETE", "/indexes/products/documents"),
    ("DELETE", "/indexes/products"),
    ("POST", "/indexes"),
    ("PATCH", "/indexes/products/settings"),
    ("DELETE", "/indexes/products/settings"),
    ("POST", "/indexes/products/documents/delete-batch"),
    ("POST", "/indexes/products/documents/delete"),
    ("POST", "/indexes/products/documents/edit"),
    ("POST", "/swap-indexes"),
    ("GET", "/keys"),
    ("POST", "/keys"),
    ("POST", "/dumps"),
    ("POST", "/snapshots"),
    ("POST", "/tasks/cancel"),
    ("DELETE", "/tasks"),
    ("GET", "/indexes/products/../../keys"),
    ("POST", "/indexes/products/search/../documents"),
    ("PATCH", "/experimental-features"),
])
def test_write_and_admin_endpoints_are_refused(method, path):
    with pytest.raises(ReadOnlyViolationError):
        check_endpoint(method, path)


@pytest.mark.parametrize("method,path", [
    ("GET", "/health"), ("GET", "/version"), ("GET", "/indexes"),
    ("GET", "/indexes/products/settings"), ("POST", "/indexes/products/search"),
    ("POST", "/indexes/products/facet-search"), ("POST", "/indexes/products/documents/fetch"),
])
def test_read_endpoints_pass(method, path):
    check_endpoint(method, path)
