"""read_rows pages with skip/limit (datalic_db_core.SupportsRowRead).

Pins that the data-preview grid can page past the first page. The bug this
prevents: the preview re-showed the first documents on every Next click
because the driver had no read_rows and fell back to sample() ($sample is
random and has no offset).

Also pins that read_rows reads in a stable order (by _id), unlike sample().
"""

import asyncio

from datalic_mongodb.connector import MongoDBConnector


class _FakeCursor:
    def __init__(self, cap: dict):
        self.cap = cap

    def sort(self, *args):
        self.cap["sort"] = args
        return self

    def skip(self, n):
        self.cap["skip"] = n
        return self

    def limit(self, n):
        self.cap["limit"] = n
        return self

    async def to_list(self, n):
        return []


class _FakeCollection:
    def __init__(self, cap: dict):
        self.cap = cap

    def find(self, *args, **kwargs):
        self.cap["find"] = (args, kwargs)
        return _FakeCursor(self.cap)


class _FakeDB:
    def __init__(self, cap: dict):
        self.cap = cap

    def __getitem__(self, name):
        self.cap["collection"] = name
        return _FakeCollection(self.cap)


class _FakeClient:
    def __init__(self, cap: dict):
        self.cap = cap

    def __getitem__(self, name):
        return _FakeDB(self.cap)


def test_read_rows_uses_skip_limit_and_stable_sort():
    cap: dict = {}
    conn = MongoDBConnector.__new__(MongoDBConnector)
    # _db is a read-only property returning self._client[self._db_name].
    conn._db_name = "testdb"
    conn._client = _FakeClient(cap)
    asyncio.run(conn.read_rows("orders", limit=50, offset=100))
    assert cap["collection"] == "orders"
    assert cap["skip"] == 100
    assert cap["limit"] == 50
    assert cap["sort"] == ("_id", 1)
