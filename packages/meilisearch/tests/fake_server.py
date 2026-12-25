"""A tiny in-memory Meilisearch stand-in served through ``httpx.MockTransport``.

It answers the read endpoints the connector uses with canned-but-coherent
responses built from ``sample_data`` and records every request, so tests can
assert both the result shape and that nothing but read endpoints was called.
"""

from __future__ import annotations

import json
from typing import Any

import httpx

from tests.sample_data import ARTICLES, PRODUCTS

FILTERABLE = ["brand", "category", "in_stock", "price", "tags"]


class FakeMeili:
    def __init__(self) -> None:
        self.requests: list[tuple[str, str, Any]] = []
        self.indexes = {"products": PRODUCTS, "articles": ARTICLES}
        self.next_response: dict[str, Any] | None = None

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        path = request.url.path
        self.requests.append((request.method, path, body))
        if self.next_response is not None and path.endswith(("/search", "/facet-search")):
            resp, self.next_response = self.next_response, None
            return httpx.Response(200, json=resp)
        if path == "/health":
            return httpx.Response(200, json={"status": "available"})
        if path == "/version":
            return httpx.Response(200, json={"pkgVersion": "1.12.0"})
        if path == "/stats":
            return httpx.Response(200, json={
                "databaseSize": 4096, "lastUpdate": None,
                "indexes": {k: {"numberOfDocuments": len(v)} for k, v in self.indexes.items()},
            })
        if path == "/indexes":
            results = [{"uid": k, "primaryKey": "id"} for k in self.indexes]
            return httpx.Response(200, json={"results": results, "total": len(results),
                                             "offset": 0, "limit": 200})
        parts = path.strip("/").split("/")
        uid = parts[1]
        docs = self.indexes.get(uid)
        if docs is None:
            return httpx.Response(404, json={"message": f"Index `{uid}` not found.",
                                             "code": "index_not_found"})
        tail = "/".join(parts[2:])
        if tail == "":
            return httpx.Response(200, json={"uid": uid, "primaryKey": "id"})
        if tail == "settings":
            return httpx.Response(200, json={
                "filterableAttributes": FILTERABLE, "sortableAttributes": ["price"],
                "searchableAttributes": ["*"], "faceting": {"maxValuesPerFacet": 100},
                "embedders": {"default": {"source": "userProvided", "dimensions": 64}},
            })
        if tail == "stats":
            dist: dict[str, int] = {}
            for d in docs:
                for k, v in d.items():
                    if v is not None:
                        dist[k] = dist.get(k, 0) + 1
            return httpx.Response(200, json={"numberOfDocuments": len(docs),
                                             "isIndexing": False, "fieldDistribution": dist})
        if tail == "search":
            return httpx.Response(200, json=self._search(docs, body or {}))
        if tail == "documents/fetch":
            limit = int((body or {}).get("limit", 20))
            return httpx.Response(200, json={"results": docs[:limit], "total": len(docs),
                                             "offset": 0, "limit": limit})
        return httpx.Response(404, json={"message": "not found"})

    @staticmethod
    def _search(docs: list[dict], body: dict) -> dict:
        limit = body.get("limit", 20) if "hitsPerPage" not in body else body["hitsPerPage"]
        hits = [dict(d) for d in docs[: int(limit)]]
        if body.get("showRankingScore"):
            for i, h in enumerate(hits):
                h["_rankingScore"] = round(1.0 - i * 0.05, 3)
        resp: dict[str, Any] = {"hits": hits, "query": body.get("q", "")}
        if "hitsPerPage" in body:
            resp["totalHits"] = len(docs)
        else:
            resp["estimatedTotalHits"] = len(docs)
        facets = body.get("facets") or []
        if facets:
            dist: dict[str, dict[str, int]] = {}
            stats: dict[str, dict[str, float]] = {}
            for f in facets:
                counts: dict[str, int] = {}
                nums = []
                for d in docs:
                    v = d.get(f)
                    for item in (v if isinstance(v, list) else [v]):
                        if item is None:
                            continue
                        counts[str(item).lower() if isinstance(item, bool) else str(item)] = (
                            counts.get(str(item).lower() if isinstance(item, bool) else str(item), 0) + 1
                        )
                        if isinstance(item, (int, float)) and not isinstance(item, bool):
                            nums.append(item)
                dist[f] = counts
                if nums:
                    stats[f] = {"min": min(nums), "max": max(nums)}
            resp["facetDistribution"] = dist
            resp["facetStats"] = stats
        if "IS NULL" in str(body.get("filter", "")):
            resp["totalHits"] = 0
        return resp
