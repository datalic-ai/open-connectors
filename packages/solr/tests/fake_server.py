"""In-memory Solr stand-in served through ``httpx.MockTransport``.

Answers the read endpoints with responses shaped like Solr 9's (built from
``sample_data``) and records every request, so tests can assert the request
bodies and that nothing but reads was sent. Facet responses are canned per
test through ``next_select``.
"""

from __future__ import annotations

import json
from typing import Any

import httpx

from tests.sample_data import ARTICLES, DIM, PRODUCTS

FIELDS = {
    "products": [
        {"name": "id", "type": "string", "required": True, "indexed": True, "stored": True},
        {"name": "name", "type": "text_general", "indexed": True, "stored": True},
        {"name": "brand", "type": "string", "indexed": True, "stored": True, "docValues": True},
        {"name": "category", "type": "string", "docValues": True},
        {"name": "price", "type": "pdouble", "docValues": True},
        {"name": "in_stock", "type": "boolean"},
        {"name": "stock_qty", "type": "pint"},
        {"name": "tags", "type": "string", "multiValued": True},
        {"name": "created_at", "type": "pdate"},
        {"name": "embedding", "type": "knn_vector_64"},
        {"name": "_version_", "type": "plong"},
    ],
    "articles": [
        {"name": "id", "type": "string", "required": True},
        {"name": "title", "type": "text_general"},
        {"name": "topic", "type": "string"},
        {"name": "views", "type": "pint"},
        {"name": "embedding", "type": "knn_vector_64"},
    ],
}
FIELD_TYPES = [
    {"name": "string", "class": "solr.StrField"},
    {"name": "text_general", "class": "solr.TextField"},
    {"name": "pdouble", "class": "solr.DoublePointField"},
    {"name": "pint", "class": "solr.IntPointField"},
    {"name": "plong", "class": "solr.LongPointField"},
    {"name": "pdate", "class": "solr.DatePointField"},
    {"name": "boolean", "class": "solr.BoolField"},
    {"name": "knn_vector_64", "class": "solr.DenseVectorField", "vectorDimension": DIM,
     "similarityFunction": "cosine"},
]


class FakeSolr:
    def __init__(self, *, cloud: bool = True) -> None:
        self.requests: list[tuple[str, str, dict, Any]] = []
        self.docs = {"products": PRODUCTS, "articles": ARTICLES}
        self.cloud = cloud
        self.next_select: dict[str, Any] | None = None

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        path = request.url.path
        params = dict(request.url.params)
        self.requests.append((request.method, path, params, body))
        if path == "/solr/admin/info/system":
            return httpx.Response(200, json={"lucene": {"solr-spec-version": "9.7.0"}})
        if path == "/solr/admin/collections":
            if not self.cloud:
                return httpx.Response(400, json={"error": {"msg": "Solr instance is not running in SolrCloud mode."}})
            return httpx.Response(200, json={"collections": list(self.docs)})
        if path == "/solr/admin/cores":
            return httpx.Response(200, json={"status": {n: {"name": n} for n in self.docs}})
        parts = path.split("/")
        name = parts[2]
        if name not in self.docs:
            return httpx.Response(404, json={"error": {"msg": "not found"}})
        tail = "/".join(parts[3:])
        if tail == "schema/fields":
            return httpx.Response(200, json={"fields": FIELDS[name]})
        if tail == "schema/fieldtypes":
            return httpx.Response(200, json={"fieldTypes": FIELD_TYPES})
        if tail == "select":
            if self.next_select is not None:
                out, self.next_select = self.next_select, None
                return httpx.Response(200, json=out)
            docs = self.docs[name]
            limit = int((body or {}).get("limit", 10))
            rows = [{**d, "_version_": 1} for d in docs[:limit]]
            if "knn" in str((body or {}).get("query", "")):
                rows = [{**r, "embedding": [0.0] * DIM, "score": round(0.9 - i * 0.05, 3)}
                        for i, r in enumerate(rows)]
            return httpx.Response(200, json={"response": {"numFound": len(docs), "start": 0,
                                                          "docs": rows}})
        return httpx.Response(404, json={"error": {"msg": "no handler"}})
