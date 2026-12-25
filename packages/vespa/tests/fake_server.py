"""In-memory Vespa stand-in served through ``httpx.MockTransport``.

Vespa's container image is too large for this machine's live-test budget, so
the suite runs against this fake. Responses follow the Query API's JSON result
format (``root.fields.totalCount``, hit ``children``, ``group:root`` grouping
trees) and the config server's application-content API; every request is
recorded so tests can assert bodies and that only reads were sent.
"""

from __future__ import annotations

import json
from typing import Any

import httpx

from tests.sample_data import ARTICLES, PRODUCTS

PRODUCT_SD = """
schema product {
    document product {
        field id type string {
            indexing: summary | attribute
        }
        field name type string {
            indexing: summary | index
        }
        field brand type string {
            indexing: summary | attribute
        }
        field price type double {
            indexing: summary | attribute
        }
        field in_stock type bool {
            indexing: summary | attribute
        }
        field tags type array<string> {
            indexing: summary | attribute
        }
        field embedding type tensor<float>(x[64]) {
            indexing: attribute | index
            attribute { distance-metric: angular }
        }
    }
    rank-profile semantic {
        inputs { query(q) tensor<float>(x[64]) }
        first-phase { expression: closeness(field, embedding) }
    }
}
"""

APP = ("/application/v2/tenant/default/application/default/environment/prod/region/default/"
       "instance/default/content/schemas/")


def _hits(docs: list[dict], schema: str, n: int) -> list[dict]:
    return [{"id": f"id:shop:{schema}::{d['id']}", "relevance": round(0.9 - i * 0.05, 3),
             "source": "content",
             "fields": {"sddocname": schema, "documentid": f"id:shop:{schema}::{d['id']}",
                        **d, "embedding": {"values": [0.0] * 4}}}
            for i, d in enumerate(docs[:n])]


class FakeVespa:
    def __init__(self) -> None:
        self.requests: list[tuple[str, str, Any]] = []
        self.docs = {"product": PRODUCTS, "article": ARTICLES}
        self.next_result: dict[str, Any] | None = None

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        path = request.url.path
        self.requests.append((request.method, path, body))
        if path == "/state/v1/health":
            return httpx.Response(200, json={"status": {"code": "up"}})
        if path == "/ApplicationStatus":
            return httpx.Response(200, json={"application": {"vespa": {"version": "8.400.1"}}})
        if path == APP:
            return httpx.Response(200, json=[f"http://cfg:19071{APP}product.sd",
                                             f"http://cfg:19071{APP}article.sd"])
        if path == APP + "product.sd":
            return httpx.Response(200, text=PRODUCT_SD)
        if path == "/search/":
            if self.next_result is not None:
                out, self.next_result = self.next_result, None
                return httpx.Response(200, json=out)
            yql = body["yql"]
            schema = yql.split(" from ", 1)[1].split()[0]
            if schema not in self.docs:
                return httpx.Response(200, json={"root": {"errors": [
                    {"code": 4, "message": f"Could not resolve source ref '{schema}'"}]}})
            docs = self.docs[schema]
            n = 0 if "limit 0" in yql else int(body.get("hits", 10))
            return httpx.Response(200, json={"root": {
                "id": "toplevel", "relevance": 1.0,
                "fields": {"totalCount": len(docs)},
                "children": _hits(docs, schema, n)}})
        return httpx.Response(404, text="not found")
