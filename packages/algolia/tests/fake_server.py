"""In-memory Algolia stand-in served through ``httpx.MockTransport``.

Algolia is cloud-only, so this fake is what the suite runs against. It
answers the read endpoints with responses built from ``sample_data`` (the
shapes follow Algolia's REST API reference) and records every request.
"""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import unquote

import httpx

from tests.sample_data import ARTICLES, PRODUCTS

FACETABLE = ["brand", "category", "in_stock", "price", "tags", "searchable(name)"]


def _records(docs: list[dict]) -> list[dict]:
    return [{"objectID": d["id"], **{k: v for k, v in d.items() if k != "id"}} for d in docs]


class FakeAlgolia:
    def __init__(self, *, deny: tuple[str, ...] = ()) -> None:
        self.requests: list[tuple[str, str, Any, dict]] = []
        self.indexes = {"products": _records(PRODUCTS), "articles": _records(ARTICLES)}
        self.deny = deny

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        path = request.url.raw_path.decode().split("?")[0]
        self.requests.append((request.method, path, body, dict(request.headers)))
        if any(path.endswith(d) or path == d for d in self.deny):
            return httpx.Response(403, json={"message": "Method not allowed with this API key",
                                             "status": 403})
        if path == "/1/indexes":
            return httpx.Response(200, json={"items": [
                {"name": n, "entries": len(r), "dataSize": 1000} for n, r in self.indexes.items()
            ], "nbPages": 1})
        parts = path.split("/")
        name = unquote(parts[3])
        records = self.indexes.get(name)
        if records is None:
            return httpx.Response(404, json={"message": "Index does not exist", "status": 404})
        tail = "/".join(parts[4:])
        if tail == "settings":
            return httpx.Response(200, json={"attributesForFaceting": FACETABLE,
                                             "searchableAttributes": ["name", "description"]})
        if tail == "query":
            return httpx.Response(200, json=self._search(records, body or {}))
        if tail == "browse":
            per = int((body or {}).get("hitsPerPage", 1000))
            start = int((body or {}).get("cursor") or 0)
            chunk = records[start:start + per]
            out: dict[str, Any] = {"hits": chunk, "nbHits": len(records)}
            if start + per < len(records):
                out["cursor"] = str(start + per)
            return httpx.Response(200, json=out)
        if tail.startswith("facets/") and tail.endswith("/query"):
            facet = unquote(parts[5])
            counts: dict[str, int] = {}
            for r in records:
                v = r.get(facet)
                if v is not None and str(v).lower().startswith(str(body.get("facetQuery", "")).lower()):
                    counts[str(v)] = counts.get(str(v), 0) + 1
            return httpx.Response(200, json={"facetHits": [
                {"value": k, "highlighted": k, "count": c} for k, c in counts.items()]})
        return httpx.Response(404, json={"message": "not found"})

    @staticmethod
    def _search(records: list[dict], body: dict) -> dict:
        per = int(body.get("hitsPerPage", body.get("length", 20)))
        first = int(body.get("offset", 0)) if "offset" in body else int(body.get("page", 0)) * per
        hits = [{**r, "_highlightResult": {"name": {"value": r.get("name")}}}
                for r in records[first:first + per]]
        out: dict[str, Any] = {"hits": hits, "nbHits": len(records), "page": 0,
                               "hitsPerPage": per}
        facets = body.get("facets") or []
        allowed = {f.replace("searchable(", "").rstrip(")") for f in FACETABLE}
        if facets:
            out["facets"], out["facets_stats"] = {}, {}
            for f in facets:
                if f not in allowed:
                    continue
                counts: dict[str, int] = {}
                nums = []
                for r in records:
                    v = r.get(f)
                    for item in (v if isinstance(v, list) else [v]):
                        if item is None:
                            continue
                        key = str(item).lower() if isinstance(item, bool) else str(item)
                        counts[key] = counts.get(key, 0) + 1
                        if isinstance(item, (int, float)) and not isinstance(item, bool):
                            nums.append(item)
                out["facets"][f] = counts
                if nums:
                    out["facets_stats"][f] = {"min": min(nums), "max": max(nums),
                                              "avg": sum(nums) / len(nums), "sum": sum(nums)}
        return out
