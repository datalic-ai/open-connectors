"""Fake WeaviateAsyncClient for unit tests — records calls, returns canned data.

Aggregate results use the real weaviate-client model classes
(``AggregateReturn``, ``AggregateGroup``, ``AggregateNumber``, ...) so
normalization is exercised against the shapes the driver sees in
production. Collection configs and returned objects are heavyweight
pydantic/dataclass models, so light stand-ins exposing only the attributes
the connector reads take their place.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from weaviate.collections.classes.aggregate import (
    AggregateGroup,
    AggregateGroupByReturn,
    AggregateInteger,
    AggregateNumber,
    AggregateReturn,
    AggregateText,
    GroupedBy,
)
from weaviate.collections.classes.config import DataType, VectorDistances


def collection_config(
    properties: list[Any] | None = None,
    vector_config: dict[str, Any] | None = None,
    mt_enabled: bool = False,
    vectorizer: Any = None,
    vector_index_config: Any = None,
) -> SimpleNamespace:
    """CollectionConfig stand-in with the attributes the connector reads."""
    return SimpleNamespace(
        properties=properties or [],
        vector_config=vector_config,
        vectorizer=vectorizer,
        vector_index_config=vector_index_config,
        multi_tenancy_config=SimpleNamespace(enabled=mt_enabled),
    )


def prop(
    name: str, data_type: str, nested: list[Any] | None = None,
    description: str | None = None,
) -> SimpleNamespace:
    """Declared-property stand-in (real ``DataType`` enum for the type)."""
    return SimpleNamespace(
        name=name, data_type=DataType(data_type),
        nested_properties=nested, description=description,
    )


def named_vector(
    vectorizer: str = "none",
    metric: VectorDistances = VectorDistances.COSINE,
    model: Any = None,
) -> SimpleNamespace:
    """Named-vector config stand-in (``vector_config`` map values)."""
    return SimpleNamespace(
        vectorizer=SimpleNamespace(
            vectorizer=vectorizer, model=model, source_properties=None,
        ),
        vector_index_config=SimpleNamespace(distance_metric=metric),
    )


def obj(
    uuid: Any, properties: dict[str, Any] | None = None,
    distance: float | None = None, certainty: float | None = None,
    score: float | None = None, vector: dict[str, list[float]] | None = None,
) -> SimpleNamespace:
    """Returned-object stand-in (uuid + properties + metadata + vector)."""
    return SimpleNamespace(
        uuid=uuid,
        properties=properties or {},
        metadata=SimpleNamespace(
            distance=distance, certainty=certainty, score=score,
            explain_score=None,
        ),
        vector=vector or {},
    )


def agg_number(
    count: int | None = None, mean: float | None = None,
    sum_: float | None = None, minimum: float | None = None,
    maximum: float | None = None, median: float | None = None,
    mode: float | None = None,
) -> AggregateNumber:
    return AggregateNumber(
        count=count, maximum=maximum, mean=mean, median=median,
        minimum=minimum, mode=mode, sum_=sum_,
    )


def agg_integer(
    count: int | None = None, mean: float | None = None,
    sum_: int | None = None, minimum: int | None = None,
    maximum: int | None = None, median: float | None = None,
    mode: int | None = None,
) -> AggregateInteger:
    return AggregateInteger(
        count=count, maximum=maximum, mean=mean, median=median,
        minimum=minimum, mode=mode, sum_=sum_,
    )


def agg_text(count: int | None = None) -> AggregateText:
    return AggregateText(count=count, top_occurrences=[])


def agg_return(total_count: int, properties: dict[str, Any] | None = None) -> AggregateReturn:
    return AggregateReturn(properties=properties or {}, total_count=total_count)


def agg_group(
    prop_name: str, value: Any, total_count: int,
    properties: dict[str, Any] | None = None,
) -> AggregateGroup:
    return AggregateGroup(
        grouped_by=GroupedBy(prop=prop_name, value=value),
        properties=properties or {}, total_count=total_count,
    )


def agg_grouped(groups: list[AggregateGroup]) -> AggregateGroupByReturn:
    return AggregateGroupByReturn(groups=groups)


class _FakeQuery:
    def __init__(self, client: "FakeWeaviateClient", collection: "FakeCollection") -> None:
        self._client = client
        self._collection = collection

    def _record(self, method: str, kwargs: dict[str, Any]) -> None:
        kwargs = dict(kwargs)
        kwargs["_collection"] = self._collection.name
        kwargs["_tenant"] = self._collection.tenant
        self._client.calls.append((method, kwargs))

    async def near_vector(self, **kwargs):
        self._record("near_vector", kwargs)
        return SimpleNamespace(objects=self._collection.query_objects)

    async def bm25(self, **kwargs):
        self._record("bm25", kwargs)
        return SimpleNamespace(objects=self._collection.query_objects)

    async def hybrid(self, **kwargs):
        self._record("hybrid", kwargs)
        return SimpleNamespace(objects=self._collection.query_objects)

    async def fetch_objects(self, **kwargs):
        self._record("fetch_objects", kwargs)
        return SimpleNamespace(objects=self._collection.query_objects)


class _FakeAggregate:
    def __init__(self, client: "FakeWeaviateClient", collection: "FakeCollection") -> None:
        self._client = client
        self._collection = collection

    async def over_all(self, **kwargs):
        kwargs = dict(kwargs)
        kwargs["_collection"] = self._collection.name
        kwargs["_tenant"] = self._collection.tenant
        self._client.calls.append(("over_all", kwargs))
        return self._collection.aggregate_result


class _FakeConfig:
    def __init__(self, client: "FakeWeaviateClient", collection: "FakeCollection") -> None:
        self._client = client
        self._collection = collection

    async def get(self):
        self._client.calls.append(("config.get", {"_collection": self._collection.name}))
        return self._collection.config_value


class _FakeTenants:
    def __init__(self, client: "FakeWeaviateClient", collection: "FakeCollection") -> None:
        self._client = client
        self._collection = collection

    async def get(self):
        self._client.calls.append(("tenants.get", {"_collection": self._collection.name}))
        return {name: SimpleNamespace(name=name) for name in self._collection.tenant_names}


class FakeCollection:
    """Stand-in for CollectionAsync with the surface the connector touches."""

    def __init__(
        self,
        name: str,
        client: "FakeWeaviateClient",
        config: SimpleNamespace,
        query_objects: list[Any] | None = None,
        aggregate_result: Any = None,
        tenant_names: list[str] | None = None,
        tenant: str | None = None,
    ) -> None:
        self.name = name
        self._client = client
        self.config_value = config
        self.query_objects = query_objects or []
        self.aggregate_result = (
            aggregate_result if aggregate_result is not None else agg_return(0)
        )
        self.tenant_names = tenant_names or []
        self.tenant = tenant
        self.query = _FakeQuery(client, self)
        self.aggregate = _FakeAggregate(client, self)
        self.config = _FakeConfig(client, self)
        self.tenants = _FakeTenants(client, self)

    def with_tenant(self, tenant: str) -> "FakeCollection":
        self._client.calls.append(
            ("with_tenant", {"_collection": self.name, "tenant": tenant})
        )
        return FakeCollection(
            self.name, self._client, self.config_value,
            query_objects=self.query_objects,
            aggregate_result=self.aggregate_result,
            tenant_names=self.tenant_names, tenant=tenant,
        )


class _FakeCollections:
    def __init__(self, client: "FakeWeaviateClient") -> None:
        self._client = client

    async def list_all(self, simple: bool = True):
        self._client.calls.append(("list_all", {"simple": simple}))
        return {
            name: col.config_value
            for name, col in self._client.collection_map.items()
        }

    def get(self, name: str) -> FakeCollection:
        try:
            return self._client.collection_map[name]
        except KeyError:
            raise RuntimeError(f"fake has no collection {name!r}")


class FakeWeaviateClient:
    """Async stub with the surface WeaviateConnector touches."""

    def __init__(
        self,
        collections: dict[str, FakeCollection] | None = None,
        version: str = "1.99.0",
    ) -> None:
        self.collection_map: dict[str, FakeCollection] = {}
        self._version = version
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.collections = _FakeCollections(self)
        for name, col in (collections or {}).items():
            self.collection_map[name] = col

    def add_collection(self, name: str, **kwargs: Any) -> FakeCollection:
        col = FakeCollection(name, self, **kwargs)
        self.collection_map[name] = col
        return col

    def last_call(self, method: str) -> dict[str, Any]:
        for name, kwargs in reversed(self.calls):
            if name == method:
                return kwargs
        raise AssertionError(f"no call to {method}; calls: {self.calls}")

    async def get_meta(self):
        self.calls.append(("get_meta", {}))
        return {"version": self._version}

    async def is_ready(self):
        self.calls.append(("is_ready", {}))
        return True

    async def close(self):
        self.calls.append(("close", {}))


def make_connector(fake: FakeWeaviateClient, **config: Any):
    """Connector wired to the fake client (no network)."""
    from datalic_weaviate import WeaviateConnector

    conn = WeaviateConnector({"host": "localhost", **config})
    conn._client = fake
    return conn
