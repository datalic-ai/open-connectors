"""Fake Pinecone SDK clients for unit tests (no network, plain dicts).

The connector's ``_as_dict`` accepts SDK model objects or plain dicts, so
the fakes return plain dicts shaped like the SDK's ``to_dict()`` output.
"""

from __future__ import annotations

from typing import Any


class FakeIndexList:
    """Shape of ``Pinecone.list_indexes()``: ``.names()`` + ``.indexes``."""

    def __init__(self, models: list[dict[str, Any]]) -> None:
        self.indexes = models

    def names(self) -> list[str]:
        return [m["name"] for m in self.indexes]


class FakeIndex:
    """Data-plane fake: query / fetch / list_paginated / describe_index_stats."""

    def __init__(
        self,
        stats: dict[str, Any] | None = None,
        matches: list[dict[str, Any]] | None = None,
        records: dict[str, dict[str, Any]] | None = None,
        list_pages: list[dict[str, Any]] | None = None,
    ) -> None:
        self.stats = stats or {"namespaces": {}, "total_vector_count": 0}
        self.matches = matches or []
        self.records = records or {}
        self.list_pages = list_pages or [{"vectors": [], "pagination": {}}]
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def describe_index_stats(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(("describe_index_stats", kwargs))
        return self.stats

    def query(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(("query", kwargs))
        return {"matches": self.matches, "namespace": kwargs.get("namespace", "")}

    def fetch(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(("fetch", kwargs))
        ids = kwargs.get("ids") or []
        return {"vectors": {i: self.records[i] for i in ids if i in self.records}}

    def list_paginated(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(("list_paginated", kwargs))
        token = kwargs.get("pagination_token")
        page_number = 0
        if token is not None:
            # Tokens are "page-<n>" in the fake.
            page_number = int(token.split("-", 1)[1])
        return self.list_pages[page_number]


class FakePinecone:
    """Control-plane fake: list_indexes / describe_index / Index."""

    def __init__(
        self,
        index_models: list[dict[str, Any]],
        data: dict[str, FakeIndex] | None = None,
    ) -> None:
        self.index_models = index_models
        self.data = data or {}
        self.calls: list[tuple[str, Any]] = []

    def list_indexes(self) -> FakeIndexList:
        self.calls.append(("list_indexes", None))
        return FakeIndexList(self.index_models)

    def describe_index(self, name: str) -> dict[str, Any]:
        self.calls.append(("describe_index", name))
        for model in self.index_models:
            if model["name"] == name:
                return model
        raise KeyError(f"index not found: {name}")

    def Index(self, name: str) -> FakeIndex:  # noqa: N802 — SDK spelling
        self.calls.append(("Index", name))
        return self.data.setdefault(name, FakeIndex())


SERVERLESS_MODEL = {
    "name": "products",
    "dimension": 4,
    "metric": "cosine",
    "host": "products-abc.svc.pinecone.io",
    "spec": {"serverless": {"cloud": "aws", "region": "us-east-1"}},
}

POD_MODEL = {
    "name": "legacy",
    "dimension": 4,
    "metric": "euclidean",
    "host": "legacy-abc.svc.pinecone.io",
    "spec": {"pod": {"environment": "us-east1-gcp", "pod_type": "p1.x1"}},
}


def make_connector(pc: FakePinecone):
    """Connector with the fake control-plane client pre-attached."""
    from datalic_pinecone import PineconeConnector

    conn = PineconeConnector({"api_key": "test-key"})
    conn._pc = pc
    return conn
