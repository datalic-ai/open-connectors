"""The driver never embeds: a query carrying an unresolved ``embed_text``
key raises before any client call — that is a harness bug (text-to-vector
resolution lives above the driver), not a user error."""

import asyncio

import pytest

from datalic_qdrant import QdrantConnector
from tests.fake_client import FakeQdrantClient


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def test_unresolved_embed_text_raises_before_any_client_call():
    conn = QdrantConnector({"host": "localhost"})
    fake = FakeQdrantClient()
    conn._client = fake
    with pytest.raises(ValueError, match="embed_text"):
        _run(conn.execute({
            "op": "search", "collection": "articles",
            "embed_text": "find articles about databases",
        }))
    assert fake.calls == []


def test_embed_text_raises_even_when_a_vector_is_also_present():
    """A leftover embed_text next to a resolved vector still signals a
    harness bug — the resolution layer should have consumed the key."""
    conn = QdrantConnector({"host": "localhost"})
    conn._client = FakeQdrantClient()
    with pytest.raises(ValueError, match="embed_text"):
        _run(conn.execute({
            "op": "search", "collection": "articles",
            "embed_text": "text", "vector": [0.1, 0.2],
        }))
