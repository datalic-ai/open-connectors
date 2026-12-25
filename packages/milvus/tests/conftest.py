"""Shared fakes: an in-memory stand-in for ``pymilvus.MilvusClient``.

The unit tests never talk to a live Milvus server. ``FakeMilvusClient``
implements just enough of the client API (search / query / get / count via
query(count(*)) / writes / metadata calls) with deterministic squared-L2
ordering, and records every call — so tests pin the connector's dispatch,
normalization, load-state gating, and policy behavior at the client seam
(including the exact expression string handed to Milvus), not the driver
library.
"""

from __future__ import annotations

from typing import Any

import pytest
from pymilvus import DataType

from datalic_milvus import MilvusConnector


class FakeLoadState:
    """Mimics a pymilvus LoadState enum member (the connector reads .name)."""

    def __init__(self, name: str) -> None:
        self.name = name


def _sq_l2(a: list[float], b: list[float]) -> float:
    return sum((x - y) ** 2 for x, y in zip(a, b))


class FakeCollection:
    """In-memory Milvus collection: declared fields + records + index info."""

    def __init__(
        self,
        name: str,
        fields: list[dict[str, Any]],
        records: list[dict[str, Any]] | None = None,
        indexes: dict[str, dict[str, Any]] | None = None,
        load_state: str = "Loaded",
        partitions: list[str] | None = None,
        enable_dynamic_field: bool = False,
    ) -> None:
        self.name = name
        self.fields = fields
        self.records = list(records or [])
        self.indexes = dict(indexes or {})
        self.load_state = load_state
        self.partitions = list(partitions or ["_default"])
        self.enable_dynamic_field = enable_dynamic_field

    @property
    def pk(self) -> str:
        return next(f["name"] for f in self.fields if f.get("is_primary"))

    @property
    def vector_field(self) -> str:
        return next(
            f["name"] for f in self.fields
            if getattr(f["type"], "name", str(f["type"])).endswith("VECTOR")
        )


class FakeMilvusClient:
    """In-memory MilvusClient. Records every call in ``self.calls``."""

    def __init__(self, collections: list[FakeCollection] | None = None) -> None:
        self._collections = {c.name: c for c in (collections or [])}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def _col(self, name: str) -> FakeCollection:
        if name not in self._collections:
            raise ValueError(f"collection not found: {name}")
        return self._collections[name]

    # --- metadata ---

    def list_collections(self) -> list[str]:
        self.calls.append(("list_collections", {}))
        return list(self._collections)

    def describe_collection(self, collection_name: str) -> dict[str, Any]:
        self.calls.append(("describe_collection", {"collection_name": collection_name}))
        col = self._col(collection_name)
        return {
            "collection_name": col.name,
            "fields": [dict(f) for f in col.fields],
            "enable_dynamic_field": col.enable_dynamic_field,
        }

    def list_indexes(self, collection_name: str) -> list[str]:
        self.calls.append(("list_indexes", {"collection_name": collection_name}))
        return list(self._col(collection_name).indexes)

    def describe_index(self, collection_name: str, index_name: str) -> dict[str, Any]:
        self.calls.append(("describe_index", {
            "collection_name": collection_name, "index_name": index_name,
        }))
        return dict(self._col(collection_name).indexes[index_name])

    def get_collection_stats(self, collection_name: str) -> dict[str, Any]:
        self.calls.append(("get_collection_stats", {"collection_name": collection_name}))
        return {"row_count": len(self._col(collection_name).records)}

    def get_load_state(self, collection_name: str) -> dict[str, Any]:
        self.calls.append(("get_load_state", {"collection_name": collection_name}))
        return {"state": FakeLoadState(self._col(collection_name).load_state)}

    def list_partitions(self, collection_name: str) -> list[str]:
        self.calls.append(("list_partitions", {"collection_name": collection_name}))
        return list(self._col(collection_name).partitions)

    def get_server_version(self) -> str:
        self.calls.append(("get_server_version", {}))
        return "v9.9-test"

    def close(self) -> None:
        self.calls.append(("close", {}))

    # --- reads ---

    def search(
        self, collection_name: str, data=None, filter="", limit=10,
        output_fields=None, search_params=None, partition_names=None,
        anns_field=None, **kwargs,
    ) -> list[list[dict[str, Any]]]:
        self.calls.append(("search", {
            "collection_name": collection_name, "data": data, "filter": filter,
            "limit": limit, "output_fields": output_fields,
            "search_params": search_params, "partition_names": partition_names,
            "anns_field": anns_field,
        }))
        col = self._col(collection_name)
        vfield = anns_field or col.vector_field
        out: list[list[dict[str, Any]]] = []
        for qv in data:
            scored = sorted(col.records, key=lambda r: _sq_l2(qv, r[vfield]))
            hits = []
            for r in scored[:limit]:
                entity = {
                    f: r.get(f) for f in (output_fields or []) if f in r
                }
                # Mirror the pymilvus 2.6 hit shape: the primary key rides
                # under its ACTUAL field name, not a literal "id" key.
                hits.append({
                    col.pk: r[col.pk],
                    "distance": _sq_l2(qv, r[vfield]),
                    "entity": entity,
                })
            out.append(hits)
        return out

    def query(
        self, collection_name: str, filter="", output_fields=None,
        limit=None, offset=None, partition_names=None, ids=None, **kwargs,
    ) -> list[dict[str, Any]]:
        self.calls.append(("query", {
            "collection_name": collection_name, "filter": filter,
            "output_fields": output_fields, "limit": limit, "offset": offset,
            "partition_names": partition_names, "ids": ids,
        }))
        col = self._col(collection_name)
        if output_fields == ["count(*)"]:
            return [{"count(*)": len(col.records)}]
        recs = col.records
        if offset:
            recs = recs[offset:]
        if limit is not None:
            recs = recs[:limit]
        return [
            {f: r.get(f) for f in (output_fields or []) if f in r}
            for r in recs
        ]

    def get(
        self, collection_name: str, ids, output_fields=None,
        partition_names=None, **kwargs,
    ) -> list[dict[str, Any]]:
        self.calls.append(("get", {
            "collection_name": collection_name, "ids": ids,
            "output_fields": output_fields, "partition_names": partition_names,
        }))
        col = self._col(collection_name)
        wanted = ids if isinstance(ids, list) else [ids]
        return [
            {f: r.get(f) for f in (output_fields or []) if f in r}
            for r in col.records if r[col.pk] in wanted
        ]

    # --- writes ---

    def insert(self, collection_name: str, data, partition_name="", **kwargs):
        self.calls.append(("insert", {
            "collection_name": collection_name, "data": data,
            "partition_name": partition_name,
        }))
        rows = data if isinstance(data, list) else [data]
        self._col(collection_name).records.extend(dict(r) for r in rows)
        return {"insert_count": len(rows)}

    def upsert(self, collection_name: str, data, partition_name="", **kwargs):
        self.calls.append(("upsert", {
            "collection_name": collection_name, "data": data,
            "partition_name": partition_name,
        }))
        rows = data if isinstance(data, list) else [data]
        return {"upsert_count": len(rows)}

    def delete(
        self, collection_name: str, ids=None, filter=None,
        partition_name="", **kwargs,
    ):
        self.calls.append(("delete", {
            "collection_name": collection_name, "ids": ids, "filter": filter,
            "partition_name": partition_name,
        }))
        col = self._col(collection_name)
        if ids:
            before = len(col.records)
            col.records = [r for r in col.records if r[col.pk] not in ids]
            return {"delete_count": before - len(col.records)}
        return {"delete_count": 0}


ARTICLES_FIELDS = [
    {"name": "article_id", "type": DataType.INT64, "params": {}, "is_primary": True},
    {"name": "title", "type": DataType.VARCHAR, "params": {"max_length": 256}},
    {"name": "topic", "type": DataType.VARCHAR, "params": {"max_length": 64}},
    {"name": "year", "type": DataType.INT64, "params": {}},
    {"name": "featured", "type": DataType.BOOL, "params": {}},
    {"name": "embedding", "type": DataType.FLOAT_VECTOR, "params": {"dim": 4}},
]

ARTICLES_RECORDS = [
    {"article_id": 1, "title": "How write-ahead logs keep data safe.",
     "topic": "storage", "year": 2024, "featured": True,
     "embedding": [1.0, 0.0, 0.0, 0.0]},
    {"article_id": 2, "title": "Choosing an index for high-churn workloads.",
     "topic": "indexing", "year": 2025, "featured": False,
     "embedding": [0.0, 1.0, 0.0, 0.0]},
    {"article_id": 3, "title": "Compaction strategies compared.",
     "topic": "storage", "year": 2026, "featured": False,
     "embedding": [0.9, 0.1, 0.0, 0.0]},
]


def make_articles(
    metric: str = "COSINE",
    load_state: str = "Loaded",
    partitions: list[str] | None = None,
) -> FakeCollection:
    return FakeCollection(
        "articles",
        fields=[dict(f) for f in ARTICLES_FIELDS],
        records=[dict(r) for r in ARTICLES_RECORDS],
        indexes={
            "embedding": {
                "field_name": "embedding",
                "index_type": "HNSW",
                "metric_type": metric,
            },
        },
        load_state=load_state,
        partitions=partitions or ["_default", "archive"],
    )


def make_connector(
    collections: list[FakeCollection] | None = None,
    *,
    read_only: bool = True,
    config: dict[str, Any] | None = None,
) -> MilvusConnector:
    cfg = {"host": "localhost", "port": 19530, "read_only": read_only}
    cfg.update(config or {})
    connector = MilvusConnector(cfg)
    if collections is None:
        collections = [make_articles()]
    connector._client = FakeMilvusClient(collections)
    return connector


@pytest.fixture
def connector() -> MilvusConnector:
    return make_connector()
