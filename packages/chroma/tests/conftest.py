"""Shared fakes: an in-memory stand-in for the chromadb client.

The unit tests never talk to a live Chroma server. ``FakeCollection``
implements just enough of the collection API (query / get / count / peek /
writes) with deterministic squared-L2 distances, and ``FakeClient`` hands
collections out by name — so tests pin the connector's dispatch,
normalization, and policy behavior, not the driver library.
"""

from __future__ import annotations

from typing import Any

import pytest

from datalic_chroma import ChromaConnector


def _match(metadata: dict[str, Any], where: dict[str, Any]) -> bool:
    """Tiny Chroma-where evaluator: $and/$or, $eq/$ne/$gt/$gte/$lt/$lte/$in,
    and bare ``{"field": value}`` equality. Enough for the tests."""
    for key, cond in where.items():
        if key == "$and":
            if not all(_match(metadata, c) for c in cond):
                return False
        elif key == "$or":
            if not any(_match(metadata, c) for c in cond):
                return False
        elif isinstance(cond, dict):
            value = metadata.get(key)
            for op, target in cond.items():
                if op == "$eq" and value != target:
                    return False
                if op == "$ne" and value == target:
                    return False
                if op == "$gt" and not (value is not None and value > target):
                    return False
                if op == "$gte" and not (value is not None and value >= target):
                    return False
                if op == "$lt" and not (value is not None and value < target):
                    return False
                if op == "$lte" and not (value is not None and value <= target):
                    return False
                if op == "$in" and value not in target:
                    return False
        else:
            if metadata.get(key) != cond:
                return False
    return True


def _sq_l2(a: list[float], b: list[float]) -> float:
    return sum((x - y) ** 2 for x, y in zip(a, b))


class FakeCollection:
    """In-memory chromadb collection. Records are dicts of
    ``{"id", "embedding", "metadata", "document"}``."""

    def __init__(
        self,
        name: str,
        metadata: dict[str, Any] | None = None,
        records: list[dict[str, Any]] | None = None,
    ) -> None:
        self.name = name
        self.metadata = metadata or {}
        self.records = list(records or [])
        self.calls: list[tuple[str, dict[str, Any]]] = []

    # --- reads ---

    def count(self) -> int:
        self.calls.append(("count", {}))
        return len(self.records)

    def peek(self, limit: int = 10) -> dict[str, Any]:
        self.calls.append(("peek", {"limit": limit}))
        recs = self.records[:limit]
        return {
            "ids": [r["id"] for r in recs],
            "embeddings": [r.get("embedding") for r in recs],
            "metadatas": [r.get("metadata") for r in recs],
            "documents": [r.get("document") for r in recs],
        }

    def get(
        self, ids=None, where=None, where_document=None,
        limit=None, offset=None, include=None,
    ) -> dict[str, Any]:
        self.calls.append(("get", {
            "ids": ids, "where": where, "where_document": where_document,
            "limit": limit, "offset": offset, "include": include,
        }))
        include = include or ["metadatas", "documents"]
        recs = self.records
        if ids:
            recs = [r for r in recs if r["id"] in ids]
        if where:
            recs = [r for r in recs if _match(r.get("metadata") or {}, where)]
        if offset:
            recs = recs[offset:]
        if limit is not None:
            recs = recs[:limit]
        out: dict[str, Any] = {"ids": [r["id"] for r in recs]}
        out["metadatas"] = (
            [r.get("metadata") for r in recs] if "metadatas" in include else None
        )
        out["documents"] = (
            [r.get("document") for r in recs] if "documents" in include else None
        )
        out["embeddings"] = (
            [r.get("embedding") for r in recs] if "embeddings" in include else None
        )
        return out

    def query(
        self, query_embeddings=None, n_results=10, where=None,
        where_document=None, include=None,
    ) -> dict[str, Any]:
        self.calls.append(("query", {
            "query_embeddings": query_embeddings, "n_results": n_results,
            "where": where, "where_document": where_document, "include": include,
        }))
        include = include or ["metadatas", "documents", "distances"]
        ids: list[list[Any]] = []
        distances: list[list[float]] = []
        metadatas: list[list[Any]] = []
        documents: list[list[Any]] = []
        embeddings: list[list[Any]] = []
        for qv in query_embeddings:
            recs = self.records
            if where:
                recs = [r for r in recs if _match(r.get("metadata") or {}, where)]
            scored = sorted(recs, key=lambda r: _sq_l2(qv, r["embedding"]))
            top = scored[:n_results]
            ids.append([r["id"] for r in top])
            distances.append([_sq_l2(qv, r["embedding"]) for r in top])
            metadatas.append([r.get("metadata") for r in top])
            documents.append([r.get("document") for r in top])
            embeddings.append([r.get("embedding") for r in top])
        return {
            "ids": ids,
            "distances": distances if "distances" in include else None,
            "metadatas": metadatas if "metadatas" in include else None,
            "documents": documents if "documents" in include else None,
            "embeddings": embeddings if "embeddings" in include else None,
        }

    # --- writes ---

    def add(self, ids=None, embeddings=None, metadatas=None, documents=None):
        self.calls.append(("add", {"ids": ids}))
        for i, id_ in enumerate(ids):
            self.records.append({
                "id": id_,
                "embedding": embeddings[i] if embeddings else None,
                "metadata": metadatas[i] if metadatas else None,
                "document": documents[i] if documents else None,
            })

    def update(self, ids=None, embeddings=None, metadatas=None, documents=None):
        self.calls.append(("update", {"ids": ids}))

    def upsert(self, ids=None, embeddings=None, metadatas=None, documents=None):
        self.calls.append(("upsert", {"ids": ids}))

    def delete(self, ids=None, where=None, where_document=None):
        self.calls.append(("delete", {"ids": ids, "where": where}))
        if ids:
            self.records = [r for r in self.records if r["id"] not in ids]


class FakeClient:
    """In-memory chromadb client handing out FakeCollections by name."""

    def __init__(
        self,
        collections: list[FakeCollection] | None = None,
        list_returns_names: bool = False,
    ) -> None:
        self._collections = {c.name: c for c in (collections or [])}
        self._list_returns_names = list_returns_names

    def heartbeat(self) -> int:
        return 1

    def get_version(self) -> str:
        return "9.9-test"

    def list_collections(self):
        if self._list_returns_names:
            return list(self._collections)
        return list(self._collections.values())

    def get_collection(self, name: str) -> FakeCollection:
        if name not in self._collections:
            raise ValueError(f"Collection {name} does not exist.")
        return self._collections[name]


ARTICLES_METADATA = {"hnsw:space": "cosine"}

ARTICLES_RECORDS = [
    {
        "id": "a1",
        "embedding": [1.0, 0.0, 0.0, 0.0],
        "metadata": {"topic": "storage", "year": 2024, "featured": True},
        "document": "How write-ahead logs keep data safe.",
    },
    {
        "id": "a2",
        "embedding": [0.0, 1.0, 0.0, 0.0],
        "metadata": {"topic": "indexing", "year": 2025, "featured": False},
        "document": "Choosing an index for high-churn workloads.",
    },
    {
        "id": "a3",
        "embedding": [0.9, 0.1, 0.0, 0.0],
        "metadata": {"topic": "storage", "year": 2026, "featured": False},
        "document": "Compaction strategies compared.",
    },
]


def make_connector(
    collections: list[FakeCollection] | None = None,
    *,
    read_only: bool = True,
    list_returns_names: bool = False,
    config: dict[str, Any] | None = None,
) -> ChromaConnector:
    cfg = {"host": "localhost", "port": 8000, "read_only": read_only}
    cfg.update(config or {})
    connector = ChromaConnector(cfg)
    if collections is None:
        collections = [FakeCollection(
            "articles", metadata=dict(ARTICLES_METADATA),
            records=[dict(r) for r in ARTICLES_RECORDS],
        )]
    connector._client = FakeClient(collections, list_returns_names=list_returns_names)
    return connector


@pytest.fixture
def connector() -> ChromaConnector:
    return make_connector()
