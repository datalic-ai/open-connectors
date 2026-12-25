"""A find-shaped query's own ``limit`` is honoured (capped by the row cap).

Symptom that motivated this test: "Which product has the highest unit price?"
was authored as a find with ``"sort": {"unit_price": -1}, "limit": 1`` and came
back as every product sorted — the find path applied only the row cap.
"""
from __future__ import annotations

import asyncio

from datalic_mongodb.connector import MongoDBConnector, _find_limit


def test_find_limit_takes_the_query_limit_under_the_cap() -> None:
    assert _find_limit(1, 1000) == 1
    assert _find_limit("3", 1000) == 3
    assert _find_limit(5000, 1000) == 1000


def test_find_limit_falls_back_to_the_cap() -> None:
    for bad in (None, 0, -2, "x", True):
        assert _find_limit(bad, 1000) == 1000


class _Cursor:
    def __init__(self) -> None:
        self.limited = None

    def sort(self, *a, **k):
        return self

    def skip(self, n):
        return self

    def limit(self, n):
        self.limited = n
        return self

    async def to_list(self, n):
        return [{"n": i} for i in range(n)][:2]


class _Coll:
    def __init__(self, cursor: _Cursor) -> None:
        self.cursor = cursor

    def find(self, filt, projection):
        return self.cursor


def test_execute_find_applies_the_limit(monkeypatch) -> None:
    cursor = _Cursor()
    c = MongoDBConnector({"database": "test"})
    monkeypatch.setattr(MongoDBConnector, "_coll", lambda self, name: _Coll(cursor))
    asyncio.new_event_loop().run_until_complete(
        c._execute_find({"collection": "products", "filter": {}, "sort": {"p": -1}, "limit": 1}, 1000))
    assert cursor.limited == 1
