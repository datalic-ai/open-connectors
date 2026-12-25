"""Pins Qdrant's collection counts (``SupportsRowCount``).

The data tree showed 0 rows for every Qdrant collection because the driver had
no count; ``count_rows`` now returns the collection's ``points_count``.
"""

import asyncio
from types import SimpleNamespace

from datalic_db_core import SupportsRowCount
from datalic_qdrant import QdrantConnector

from tests.fake_client import FakeQdrantClient


def _conn(fake: FakeQdrantClient) -> QdrantConnector:
    conn = QdrantConnector({"host": "localhost"})
    conn._client = fake
    return conn


def test_qdrant_supports_row_count():
    assert isinstance(QdrantConnector({"host": "localhost"}), SupportsRowCount)


def test_count_is_the_collections_points_count():
    fake = FakeQdrantClient(infos={"docs": SimpleNamespace(points_count=42)})
    assert asyncio.run(_conn(fake).count_rows("docs")) == 42
    assert not [c for c in fake.calls if c[0] == "count"]


def test_unset_points_count_falls_back_to_an_exact_count():
    fake = FakeQdrantClient(infos={"docs": SimpleNamespace(points_count=None)}, count_result=7)
    assert asyncio.run(_conn(fake).count_rows("docs")) == 7
    assert fake.last_call("count")["exact"] is True
