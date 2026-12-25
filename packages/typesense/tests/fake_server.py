"""In-memory Typesense stand-in served through ``httpx.MockTransport``.

Answers the read endpoints with responses built from ``sample_data`` and
records every request so tests can assert nothing but reads was sent.
"""

from __future__ import annotations

import json
from typing import Any

import httpx

from tests.sample_data import ARTICLES, DIM, PRODUCTS

SCHEMAS = {
    "products": [
        {"name": "name", "type": "string"},
        {"name": "description", "type": "string"},
        {"name": "brand", "type": "string", "facet": True},
        {"name": "category", "type": "string", "facet": True},
        {"name": "price", "type": "float", "facet": True, "sort": True},
        {"name": "rating", "type": "float", "sort": True},
        {"name": "in_stock", "type": "bool", "facet": True},
        {"name": "stock_qty", "type": "int32"},
        {"name": "tags", "type": "string[]", "facet": True},
        {"name": "created_at", "type": "string"},
        {"name": "embedding", "type": "float[]", "num_dim": DIM, "vec_dist": "cosine"},
    ],
    "articles": [
        {"name": "title", "type": "string"},
        {"name": "body", "type": "string"},
        {"name": "topic", "type": "string", "facet": True},
        {"name": "product_id", "type": "string", "optional": True, "facet": True},
        {"name": "views", "type": "int32", "sort": True},
        {"name": "published_at", "type": "string"},
        {"name": "embedding", "type": "float[]", "num_dim": DIM, "vec_dist": "cosine"},
    ],
}


class FakeTypesense:
    def __init__(self) -> None:
        self.requests: list[tuple[str, str, Any]] = []
        self.docs = {"products": PRODUCTS, "articles": ARTICLES}
        self.next_result: dict[str, Any] | None = None

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def _collection(self, name: str) -> dict:
        return {"name": name, "num_documents": len(self.docs[name]),
                "fields": SCHEMAS[name], "created_at": 1}

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        path = request.url.path
        self.requests.append((request.method, path, body))
        if path == "/health":
            return httpx.Response(200, json={"ok": True})
        if path == "/debug":
            return httpx.Response(200, json={"state": 1, "version": "28.0"})
        if path == "/collections":
            return httpx.Response(200, json=[self._collection(n) for n in self.docs])
        if path.startswith("/collections/"):
            name = path.split("/")[2]
            if name not in self.docs:
                return httpx.Response(404, json={"message": "Not Found"})
            return httpx.Response(200, json=self._collection(name))
        if path == "/multi_search":
            search = body["searches"][0]
            if self.next_result is not None:
                result, self.next_result = self.next_result, None
                return httpx.Response(200, json={"results": [result]})
            if search["collection"] not in self.docs:
                return httpx.Response(200, json={"results": [
                    {"code": 404, "error": "Not found."}]})
            return httpx.Response(200, json={"results": [self._search(search)]})
        return httpx.Response(404, json={"message": "Not Found"})

    def _search(self, s: dict) -> dict:
        docs = self.docs[s["collection"]]
        per_page = int(s.get("per_page", s.get("limit", 10)))
        hits = []
        for i, d in enumerate(docs[:per_page]):
            hit: dict[str, Any] = {"document": dict(d)}
            if "vector_query" in s:
                hit["vector_distance"] = round(0.1 + i * 0.05, 3)
            else:
                hit["text_match"] = 100 - i
            hits.append(hit)
        out: dict[str, Any] = {"found": len(docs), "hits": hits, "page": 1}
        if s.get("facet_by"):
            facets = []
            for f in s["facet_by"].split(","):
                counts: dict[str, int] = {}
                nums = []
                for d in docs:
                    v = d.get(f)
                    for item in (v if isinstance(v, list) else [v]):
                        if item is None:
                            continue
                        key = str(item).lower() if isinstance(item, bool) else str(item)
                        counts[key] = counts.get(key, 0) + 1
                        if isinstance(item, (int, float)) and not isinstance(item, bool):
                            nums.append(item)
                entry: dict[str, Any] = {
                    "field_name": f,
                    "counts": [{"value": k, "count": c} for k, c in
                               sorted(counts.items(), key=lambda kv: -kv[1])],
                    "stats": {"total_values": len(counts)},
                }
                if nums:
                    entry["stats"].update({"min": min(nums), "max": max(nums),
                                           "avg": sum(nums) / len(nums), "sum": sum(nums)})
                facets.append(entry)
            out["facet_counts"] = facets
        return out
