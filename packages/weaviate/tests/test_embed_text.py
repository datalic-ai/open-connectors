"""The driver never embeds: a query dict that still carries an unresolved
embed_text key is a harness bug and raises before any client call."""

import asyncio

import pytest

from tests.fake_client import FakeWeaviateClient, collection_config, make_connector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


@pytest.mark.parametrize("op", ["near_vector", "bm25", "hybrid", "fetch", "aggregate"])
def test_unresolved_embed_text_raises_on_every_op(op):
    fake = FakeWeaviateClient()
    fake.add_collection("Articles", config=collection_config())
    conn = make_connector(fake)
    with pytest.raises(ValueError, match="embed_text"):
        _run(conn.execute({
            "op": op, "collection": "Articles",
            "embed_text": "what is a vector database?",
        }))
    # Nothing reached the client.
    assert fake.calls == []
