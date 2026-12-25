"""In-memory turbopuffer stand-in served through ``httpx.MockTransport``.

turbopuffer is cloud-only, so this fake is what the suite runs against. It
implements enough of the v2 query semantics (filters, attribute ordering,
ANN by cosine distance, Count / Sum aggregates with group_by) over the sample
catalog to make results meaningful, and records every request.
"""

from __future__ import annotations

import json
import math
from typing import Any

import httpx

from tests.sample_data import ARTICLES, DIM, PRODUCTS, article_text, embed, product_text


def _rows(docs, text):
    return [{**{k: v for k, v in d.items()}, "vector": embed(text(d))} for d in docs]


SCHEMAS = {
    "products": {"id": {"type": "string"}, "name": {"type": "string", "full_text_search": True},
                 "brand": {"type": "string", "filterable": True},
                 "category": {"type": "string", "filterable": True},
                 "price": {"type": "float", "filterable": True},
                 "in_stock": {"type": "bool", "filterable": True},
                 "tags": {"type": "[]string", "filterable": True},
                 "vector": {"type": f"[{DIM}]f32", "ann": True}},
    "articles": {"id": {"type": "string"}, "topic": {"type": "string", "filterable": True},
                 "product_id": {"type": "string", "filterable": True},
                 "views": {"type": "int", "filterable": True},
                 "vector": {"type": f"[{DIM}]f32", "ann": True}},
}


def _match(row: dict, f: list) -> bool:
    head = f[0]
    if head == "And":
        return all(_match(row, s) for s in f[1])
    if head == "Or":
        return any(_match(row, s) for s in f[1])
    if head == "Not":
        return not _match(row, f[1])
    attr, op, value = f
    v = row.get(attr)
    if op == "Eq":
        return v == value
    if op == "NotEq":
        return v != value
    if op == "In":
        return v in value
    if op == "NotIn":
        return v not in value
    if op in ("Lt", "Lte", "Gt", "Gte"):
        if v is None:
            return False
        return {"Lt": v < value, "Lte": v <= value, "Gt": v > value, "Gte": v >= value}[op]
    if op == "Contains":
        return value in (v or [])
    raise ValueError(op)


def _cos_dist(a, b):
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a)) or 1.0
    nb = math.sqrt(sum(x * x for x in b)) or 1.0
    return 1.0 - dot / (na * nb)


class FakeTurbopuffer:
    def __init__(self) -> None:
        self.requests: list[tuple[str, str, Any, dict]] = []
        self.data = {"products": _rows(PRODUCTS, product_text),
                     "articles": _rows(ARTICLES, article_text)}

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        path = request.url.path
        self.requests.append((request.method, path, body, dict(request.url.params)))
        if path == "/v1/namespaces":
            names = sorted(self.data)
            if request.url.params.get("cursor") == "page2":
                return httpx.Response(200, json={"namespaces": [{"id": names[1]}]})
            return httpx.Response(200, json={"namespaces": [{"id": names[0]}],
                                             "next_cursor": "page2"})
        parts = path.split("/")
        ns = parts[3]
        if ns not in self.data:
            return httpx.Response(404, json={"error": f"namespace '{ns}' not found",
                                             "status": "error"})
        if path.endswith("/schema"):
            return httpx.Response(200, json=SCHEMAS[ns])
        if path.endswith("/metadata"):
            return httpx.Response(200, json={"approx_row_count": len(self.data[ns]),
                                             "approx_logical_bytes": 1000, "created_at": "x"})
        if path.endswith("/query"):
            return httpx.Response(200, json=self._query(self.data[ns], body))
        return httpx.Response(404, json={"error": "not found"})

    def _query(self, rows: list[dict], q: dict) -> dict:
        rows = [r for r in rows if not q.get("filters") or _match(r, q["filters"])]
        top_k = int(q.get("top_k", 10))
        if "aggregate_by" in q:
            def agg(rs):
                out = {}
                for label, spec in q["aggregate_by"].items():
                    out[label] = len(rs) if spec[0] == "Count" else sum(r.get(spec[1]) or 0 for r in rs)
                return out
            if q.get("group_by"):
                groups: dict[tuple, list] = {}
                for r in rows:
                    groups.setdefault(tuple(r.get(g) for g in q["group_by"]), []).append(r)
                out = [{**dict(zip(q["group_by"], k)), **agg(v)} for k, v in groups.items()]
                return {"aggregation_groups": out[:top_k]}
            return {"aggregations": agg(rows)}
        rank = q["rank_by"]
        if rank[1] == "ANN":
            scored = sorted(((round(_cos_dist(r["vector"], rank[2]), 6), r) for r in rows),
                            key=lambda t: t[0])
            picked = [{**r, "$dist": d} for d, r in scored[:top_k]]
        else:
            picked = sorted(rows, key=lambda r: (r.get(rank[0]) is None, r.get(rank[0])),
                            reverse=rank[1] == "desc")[:top_k]
        include = q.get("include_attributes")
        out = []
        for r in picked:
            if include is True:
                row = {k: v for k, v in r.items() if k != "vector"}
            elif isinstance(include, list):
                row = {"id": r["id"], **{k: r.get(k) for k in include}}
            else:
                row = {"id": r["id"]}
            if "$dist" in r:
                row["$dist"] = r["$dist"]
            out.append(row)
        return {"rows": out}
