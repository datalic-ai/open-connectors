"""Read-only guard: every write / side-effect shape is refused, reads pass.

Symptom this protects against: a read-only connection whose search object
could carry a conversational-search parameter (which writes history), a
server-side preset the guard cannot inspect, a per-request key override, or a
collection name that walks the URL path to a write endpoint.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_typesense.read_guard import check_endpoint, validate_query

BYPASS_ATTEMPTS = [
    {"op": "import", "collection": "products", "documents": [{"id": "x"}]},
    {"op": "delete", "collection": "products", "filter_by": "price:>0"},
    {"op": "drop_collection", "collection": "products"},
    {"op": "upsert_synonym", "collection": "products"},
    {"op": "create_key", "collection": "products"},
    {"collection": "products", "q": "tent", "query_by": "name", "conversation": True,
     "conversation_model_id": "m1"},
    {"collection": "products", "q": "tent", "query_by": "name", "conversation_id": "c1"},
    {"collection": "products", "q": "*", "voice_query": "base64audio"},
    {"collection": "products", "q": "*", "preset": "stored"},
    {"collection": "products", "q": "*", "x-typesense-api-key": "admin"},
    {"collection": "products", "q": "*", "action": "delete"},
    {"collection": "products", "q": "*", "documents": [{"id": "1"}]},
    {"collection": "products", "q": "*", "fields": [{"name": "x", "type": "string"}]},
    {"collection": "products", "q": "*", "enable_analytics": True},
]

MALFORMED = [
    {"collection": "../keys", "q": "*"},
    {"collection": "products/documents", "q": "*"},
    {"collection": "", "q": "*"},
    {"q": "*"},
    {"op": "browse", "collection": "products"},
    {"collection": "products", "q": "*", "filter_by": {"price": 1}},
    "nope",
    [1, 2],
]

LEGITIMATE = [
    {"collection": "products", "q": "tent", "query_by": "name,description"},
    {"collection": "products", "q": "*", "filter_by": "price:<200 && brand:=`Lumen Co`",
     "facet_by": "brand,price", "per_page": 0},
    {"collection": "products", "q": "*", "group_by": "category", "group_limit": 2},
    {"collection": "products", "q": "*", "vector_query": "embedding:([0.1, 0.2], k:5)"},
    {"collection": "articles", "q": "stove", "query_by": "title", "sort_by": "views:desc",
     "page": 2, "per_page": 5, "include_fields": "id,title"},
    '{"collection": "products", "q": "*"}',
]


@pytest.mark.parametrize("query", BYPASS_ATTEMPTS)
def test_write_and_side_effect_shapes_are_refused(query):
    with pytest.raises(ReadOnlyViolationError):
        validate_query(query)


@pytest.mark.parametrize("query", MALFORMED)
def test_malformed_requests_raise(query):
    with pytest.raises((ValueError, ReadOnlyViolationError)):
        validate_query(query)


@pytest.mark.parametrize("query", LEGITIMATE)
def test_reads_pass(query):
    assert validate_query(query).collection in ("products", "articles")


@pytest.mark.parametrize("method,path", [
    ("POST", "/collections"),
    ("PATCH", "/collections/products"),
    ("DELETE", "/collections/products"),
    ("POST", "/collections/products/documents"),
    ("POST", "/collections/products/documents/import"),
    ("PATCH", "/collections/products/documents"),
    ("DELETE", "/collections/products/documents"),
    ("DELETE", "/collections/products/documents/p01"),
    ("GET", "/collections/products/documents/export"),
    ("PUT", "/collections/products/synonyms/s1"),
    ("PUT", "/collections/products/overrides/o1"),
    ("PUT", "/aliases/a1"),
    ("POST", "/keys"),
    ("GET", "/keys"),
    ("PUT", "/presets/p1"),
    ("POST", "/operations/snapshot"),
    ("POST", "/operations/vote"),
    ("POST", "/analytics/rules"),
    ("POST", "/conversations/models"),
    ("GET", "/collections/products/../../keys"),
    ("POST", "/collections/products/documents/search"),
])
def test_write_and_admin_endpoints_are_refused(method, path):
    with pytest.raises(ReadOnlyViolationError):
        check_endpoint(method, path)


@pytest.mark.parametrize("method,path", [
    ("GET", "/health"), ("GET", "/debug"), ("GET", "/collections"),
    ("GET", "/collections/products"), ("POST", "/multi_search"),
    ("GET", "/collections/products/documents/search"),
])
def test_read_endpoints_pass(method, path):
    check_endpoint(method, path)
