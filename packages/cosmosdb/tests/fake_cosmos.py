"""Scripted stand-in for the slice of ``azure.cosmos.aio`` the connector uses.

``responder(query, parameters, kwargs)`` returns the items for a query (or
raises); every call is recorded in ``client.queries`` so tests can assert the
exact text the connector sent.
"""

from __future__ import annotations

from typing import Any, Callable

Responder = Callable[[str, list, dict], list]


class FakeContainer:
    def __init__(self, client: "FakeCosmosClient", name: str) -> None:
        self.client = client
        self.name = name

    async def read(self, **kwargs: Any) -> dict:
        hook = kwargs.get("response_hook")
        if hook is not None:
            hook({"x-ms-resource-usage": "documentsSize=12;documentsCount=40;collectionSize=20"}, {})
        if self.name not in self.client.containers:
            raise RuntimeError(f"container {self.name} not found")
        return {"id": self.name, "partitionKey": {"paths": [self.client.containers[self.name]]}}

    def query_items(self, query: str, parameters: list | None = None, **kwargs: Any):
        self.client.queries.append((self.name, query, parameters, kwargs))
        items = self.client.responder(query, parameters or [], kwargs)

        async def gen():
            for item in items:
                yield item

        return gen()


class FakeDatabase:
    def __init__(self, client: "FakeCosmosClient") -> None:
        self.client = client

    async def read(self, **kwargs: Any) -> dict:
        if self.client.fail_read:
            raise RuntimeError("unreachable")
        hook = kwargs.get("response_hook")
        if hook is not None:
            hook({"x-ms-gatewayversion": "2.0.0"}, {})
        return {"id": "db"}

    async def list_containers(self):
        for name in sorted(self.client.containers):
            yield {"id": name, "partitionKey": {"paths": [self.client.containers[name]]}}

    def get_container_client(self, name: str) -> FakeContainer:
        return FakeContainer(self.client, name)


class FakeCosmosClient:
    def __init__(self, responder: Responder, containers: dict[str, str] | None = None) -> None:
        self.responder = responder
        self.containers = containers or {"items": "/kind"}
        self.queries: list[tuple] = []
        self.closed = False
        self.fail_read = False

    def get_database_client(self, name: str) -> FakeDatabase:
        return FakeDatabase(self)

    async def close(self) -> None:
        self.closed = True
