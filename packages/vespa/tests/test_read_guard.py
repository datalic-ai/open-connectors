"""Read-only guard: the document API, deploys and code-running parameters are refused.

Symptom this protects against: a read-only connection that could reach
``/document/v1`` (put / update / remove / visit), deploy an application
package, run a custom searcher chain, apply a stored query profile the guard
cannot see, or smuggle a second statement after the select.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_vespa.read_guard import check_endpoint, check_yql, validate_query

BYPASS_ATTEMPTS = [
    {"yql": "select * from product where true", "searchChain": "myWriter"},
    {"yql": "select * from product where true", "search.chain": "x"},
    {"yql": "select * from product where true", "queryProfile": "admin"},
    {"yql": "select * from product where true", "streaming.selection": "true"},
    {"yql": "select * from product where true", "streaming.groupname": "g"},
    {"yql": "select * from product where true", "documentid": "id:a:b::c", "put": {}},
    {"yql": "select * from product where true", "fields": {"price": {"assign": 0}}},
    {"yql": "select * from product where true", "selection": "true", "cluster": "c"},
    {"yql": "select * from product where true", "format": "xml"},
    {"yql": "select * from product where true; select * from article where true"},
    {"yql": "update product set price = 0"},
    {"yql": "delete from product where true"},
    {"yql": "  insert into product values (1)"},
    {"yql": "select * from product where true", "unknownParam": "x"},
]

MALFORMED = [
    {"query": "tent"},
    {"yql": ""},
    {"yql": 5},
    "nope",
    [1],
]

LEGITIMATE = [
    {"yql": "select * from product where true"},
    {"yql": "select * from product where userQuery()", "query": "tent", "hits": 5,
     "offset": 5, "ranking": "bm25", "ranking.matchPhase.maxHits": 100},
    {"yql": 'select * from product where brand contains "a;b" limit 0 | '
            "all(group(brand) each(output(count())))"},
    {"yql": "select * from product where {targetHits:5}nearestNeighbor(embedding, q)",
     "input.query(q)": [0.1, 0.2], "ranking": "semantic", "presentation.summary": "short"},
    {"yql": "SELECT id FROM product WHERE price < 100;", "timeout": "2s", "trace.level": 1},
    '{"yql": "select * from article where true"}',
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
    assert "yql" in validate_query(query)


def test_semicolon_inside_a_string_is_not_a_second_statement():
    check_yql('select * from product where name contains "x; delete"')


@pytest.mark.parametrize("method,path", [
    ("POST", "/document/v1/shop/product/docid/p01"),
    ("PUT", "/document/v1/shop/product/docid/p01"),
    ("DELETE", "/document/v1/shop/product/docid/p01"),
    ("GET", "/document/v1/shop/product/docid/p01"),
    ("GET", "/document/v1/"),
    ("POST", "/application/v2/tenant/default/prepareandactivate"),
    ("PUT", "/application/v2/tenant/default/session/1/prepared"),
    ("DELETE", "/application/v2/tenant/default/application/default"),
    ("GET", "/search/"),
    ("POST", "/search/../document/v1/x"),
    ("POST", "/reindex"),
    ("GET", "/application/v2/tenant/default/application/default/environment/prod/region/"
            "default/instance/default/content/services.xml"),
])
def test_write_and_admin_endpoints_are_refused(method, path):
    with pytest.raises(ReadOnlyViolationError):
        check_endpoint(method, path)


@pytest.mark.parametrize("method,path", [
    ("POST", "/search/"), ("GET", "/state/v1/health"), ("GET", "/ApplicationStatus"),
    ("GET", "/application/v2/tenant/default/application/default/environment/prod/region/"
            "default/instance/default/content/schemas/"),
    ("GET", "/application/v2/tenant/default/application/default/environment/prod/region/"
            "default/instance/default/content/schemas/product.sd"),
])
def test_read_endpoints_pass(method, path):
    check_endpoint(method, path)
