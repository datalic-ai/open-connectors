"""Read-only guard: Solr's write and code-execution paths are refused at any depth.

Symptoms this protects against: a "search" that reaches ``/update`` through
``qt``, posts an update body through ``stream.body``, fetches files through
``stream.file`` / ``stream.url``, runs a streaming expression that deletes,
renders a Velocity template (remote code execution), reads XML external
entities through ``{!xmlparser}`` — directly or nested inside ``_query_``,
``v=``, a JSON facet domain or ``defType`` — or reads another collection
through ``join fromIndex`` / ``collection``.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_solr.read_guard import check_endpoint, validate_query

C = {"collection": "products"}

BYPASS_ATTEMPTS = [
    {**C, "params": {"qt": "/update"}},
    {**C, "params": {"stream.body": "<delete><query>*:*</query></delete>"}},
    {**C, "params": {"stream.url": "http://attacker/x"}},
    {**C, "params": {"stream.file": "/etc/passwd"}},
    {**C, "params": {"commit": "true"}},
    {**C, "params": {"optimize": "true"}},
    {**C, "params": {"update.chain": "script"}},
    {**C, "params": {"expr": "delete(products, search(products, q=\"*:*\"))"}},
    {**C, "params": {"shards": "evil:8983/solr/x"}},
    {**C, "params": {"shards.qt": "/update"}},
    {**C, "params": {"wt": "velocity", "v.template": "custom",
                     "v.template.custom": "#set($x='')"}},
    {**C, "params": {"wt": "xslt", "tr": "x.xsl"}},
    {**C, "params": {"collection": "other,products"}},
    {**C, "params": {"_route_": "a!"}},
    {**C, "params": {"defType": "xmlparser", "q": "<x/>"}},
    {**C, "query": "{!xmlparser v='<!DOCTYPE a SYSTEM \"http://evil/x\"><a/>'}"},
    {**C, "query": "name:tent AND _query_:\"{!xmlparser v='<a/>'}\""},
    {**C, "query": "{!lucene v=$qq}", "params": {"qq": "{!xmlparser}x"}},
    {**C, "query": "{!edismax defType=xmlparser}tent"},
    {**C, "query": "{!type=xmlparser}<a/>"},
    {**C, "query": "{!join from=id to=product_id fromIndex=other}*:*"},
    {**C, "filter": ["brand:x", "{!xmlparser}<a/>"]},
    {**C, "params": {"fq": ["{!join fromIndex=secrets from=a to=b}*:*"]}},
    {**C, "params": {"bq": "{!xmlparser}<a/>"}},
    {**C, "params": {"facet.query": "{!xmlparser}<a/>"}},
    {**C, "query": "{!ltr model=m}"},
    {**C, "query": "{!rerank reRankQuery='{!xmlparser}<a/>'}"},
    {**C, "query": "{!lucene v='{!xmlparser'}"},
    {**C, "query": "{!xmlparser"},
    {**C, "facet": {"x": {"type": "terms", "field": "brand",
                          "domain": {"filter": "{!xmlparser}<a/>"}}}},
    {**C, "facet": {"x": {"type": "terms", "field": "brand",
                          "facet": {"y": {"type": "query", "q": "{!join fromIndex=o from=a to=b}*:*"}}}}},
    {**C, "facet": {"x": {"type": "stream", "expr": "delete()"}}},
    {**C, "params": {"json.facet": "{\"x\":{\"type\":\"query\",\"q\":\"{!xmlparser}<a/>\"}}"}},
    {**C, "query": {"xmlparser": {"query": "<a/>"}}},
    {**C, "filter": [{"lucene": {"query": "*:*"}}]},
    {**C, "add": {"doc": {"id": "x"}}},
    {**C, "delete": {"query": "*:*"}},
    {**C, "commit": {}},
    {**C, "params": {"someCustomParam": "x"}},
]

MALFORMED = [
    {"collection": "../admin", "query": "*:*"},
    {"collection": "products/update", "query": "*:*"},
    {"query": "*:*"},
    {**C, "params": "q=*:*"},
    {**C, "facet": "terms"},
    "<xml/>",
]

LEGITIMATE = [
    {**C, "query": "*:*"},
    {**C, "query": "name:tent", "filter": ["price:[* TO 200]", "{!tag=b}brand:Ridgeline"],
     "fields": "id,name", "limit": 5, "offset": 5, "sort": "price desc"},
    {**C, "query": "tent", "params": {"defType": "edismax", "qf": "name description",
                                      "mm": "2<75%", "f.brand.facet.limit": 5}},
    {**C, "query": "{!knn f=embedding topK=5}[0.1,0.2]", "filter": ["in_stock:true"]},
    {**C, "query": "*:*", "limit": 0, "facet": {
        "by_brand": {"type": "terms", "field": "brand", "limit": 10,
                     "domain": {"excludeTags": "b"},
                     "facet": {"avg_price": "avg(price)", "n": "unique(id)"}},
        "cheap": {"type": "query", "q": "price:[* TO 100]"},
        "prices": {"type": "range", "field": "price", "start": 0, "end": 600, "gap": 100}}},
    {**C, "params": {"q": "*:*", "facet": "true", "facet.field": ["{!ex=b}brand"],
                     "stats": "true", "stats.field": "price", "wt": "json"}},
    {**C, "query": "{!join from=product_id to=id}topic:care"},
    {**C, "query": "{!frange l=0 u=100}price"},
    {**C, "query": "name:\"say {hi}\""},
    '{"collection": "articles", "query": "body:stove"}',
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
    assert validate_query(query).collection in ("products", "articles")


@pytest.mark.parametrize("method,path,params", [
    ("POST", "/solr/products/update", {}),
    ("POST", "/solr/products/update/json/docs", {}),
    ("GET", "/solr/products/update", {"stream.body": "<delete/>"}),
    ("POST", "/solr/products/stream", {}),
    ("POST", "/solr/products/sql", {}),
    ("GET", "/solr/products/export", {}),
    ("POST", "/solr/products/config", {}),
    ("POST", "/solr/products/schema", {}),
    ("GET", "/solr/products/replication", {"command": "backup"}),
    ("GET", "/solr/admin/collections", {"action": "DELETE", "name": "products"}),
    ("GET", "/solr/admin/collections", {"action": "CREATE"}),
    ("GET", "/solr/admin/collections", {"action": "LIST", "name": "x"}),
    ("GET", "/solr/admin/cores", {"action": "UNLOAD", "core": "products"}),
    ("GET", "/solr/admin/cores", {}),
    ("POST", "/api/collections", {}),
    ("GET", "/solr/products/select", {"q": "*:*"}),
    ("POST", "/solr/products/select/../update", {}),
    ("POST", "/solr/admin/authentication", {}),
])
def test_write_and_admin_endpoints_are_refused(method, path, params):
    with pytest.raises(ReadOnlyViolationError):
        check_endpoint(method, path, params)


@pytest.mark.parametrize("method,path,params", [
    ("GET", "/solr/admin/info/system", {"wt": "json"}),
    ("GET", "/solr/admin/collections", {"action": "LIST"}),
    ("GET", "/solr/admin/cores", {"action": "STATUS"}),
    ("GET", "/solr/products/schema/fields", {"showDefaults": "true"}),
    ("GET", "/solr/products/schema/fieldtypes", {}),
    ("POST", "/solr/products/select", {}),
])
def test_read_endpoints_pass(method, path, params):
    check_endpoint(method, path, params)
