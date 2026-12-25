"""Fake AsyncQdrantClient for unit tests — records calls, returns canned data.

Result objects use the real qdrant-client model classes (``ScoredPoint``,
``Record``, ``CountResult``, ...) so normalization is exercised against the
shapes the driver sees in production. ``CollectionInfo`` is a heavyweight
pydantic model, so a light stand-in exposing only the attributes the
connector reads (``config.params.vectors``, ``points_count``,
``payload_schema``, ``segments_count``, ``indexed_vectors_count``,
``status``) takes its place.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from qdrant_client import models


def collection_info(
    vectors: Any,
    points_count: int = 0,
    payload_schema: dict[str, Any] | None = None,
) -> SimpleNamespace:
    """Build a CollectionInfo stand-in.

    ``vectors`` is a ``models.VectorParams`` (single unnamed vector) or a
    ``{name: VectorParams}`` dict (named vectors) — exactly what the real
    ``info.config.params.vectors`` carries.
    """
    return SimpleNamespace(
        config=SimpleNamespace(params=SimpleNamespace(vectors=vectors)),
        points_count=points_count,
        payload_schema=payload_schema or {},
        segments_count=1,
        indexed_vectors_count=points_count,
        status="green",
    )


def payload_index(data_type: str) -> SimpleNamespace:
    """PayloadIndexInfo stand-in (only ``data_type`` is read)."""
    return SimpleNamespace(data_type=models.PayloadSchemaType(data_type))


def scored_point(pid: Any, score: float, payload: dict | None = None,
                 vector: Any = None) -> models.ScoredPoint:
    return models.ScoredPoint(
        id=pid, version=0, score=score, payload=payload, vector=vector,
    )


def record(pid: Any, payload: dict | None = None, vector: Any = None) -> models.Record:
    return models.Record(id=pid, payload=payload, vector=vector)


class FakeQdrantClient:
    """Async stub with the surface QdrantConnector touches."""

    def __init__(
        self,
        *,
        collections: list[str] | None = None,
        infos: dict[str, Any] | None = None,
        query_points_result: list[models.ScoredPoint] | None = None,
        scroll_result: tuple[list[models.Record], Any] | None = None,
        count_result: int = 0,
        retrieve_result: list[models.Record] | None = None,
        version: str = "1.99.0",
    ) -> None:
        self._collections = collections or []
        self._infos = infos or {}
        self._query_points_result = query_points_result or []
        self._scroll_result = scroll_result or ([], None)
        self._count_result = count_result
        self._retrieve_result = retrieve_result or []
        self._version = version
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def last_call(self, method: str) -> dict[str, Any]:
        for name, kwargs in reversed(self.calls):
            if name == method:
                return kwargs
        raise AssertionError(f"no call to {method}; calls: {self.calls}")

    async def get_collections(self, **kwargs):
        self.calls.append(("get_collections", kwargs))
        return models.CollectionsResponse(
            collections=[models.CollectionDescription(name=n) for n in self._collections]
        )

    async def get_collection(self, collection_name: str, **kwargs):
        self.calls.append(("get_collection", {"collection_name": collection_name}))
        try:
            return self._infos[collection_name]
        except KeyError:
            raise RuntimeError(f"fake has no collection {collection_name!r}")

    async def query_points(self, **kwargs):
        self.calls.append(("query_points", kwargs))
        # The real client returns a response object whose `.points` carries
        # the ScoredPoint list — that attribute is all the connector reads.
        return SimpleNamespace(points=self._query_points_result)

    async def scroll(self, **kwargs):
        self.calls.append(("scroll", kwargs))
        return self._scroll_result

    async def count(self, **kwargs):
        self.calls.append(("count", kwargs))
        return models.CountResult(count=self._count_result)

    async def retrieve(self, **kwargs):
        self.calls.append(("retrieve", kwargs))
        return self._retrieve_result

    async def info(self):
        self.calls.append(("info", {}))
        return models.VersionInfo(title="qdrant - vector search engine",
                                  version=self._version)

    async def close(self):
        self.calls.append(("close", {}))
