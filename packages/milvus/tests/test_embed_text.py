"""The driver never embeds: an unresolved embed_text key reaching
execute() is a harness bug and raises before anything touches the client."""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.asyncio


async def test_embed_text_raises(connector):
    with pytest.raises(ValueError, match="unresolved 'embed_text'"):
        await connector.execute({
            "collection": "articles", "op": "search",
            "embed_text": "how do write-ahead logs work?",
        })
    assert connector._client.calls == []


async def test_embed_text_raises_even_on_metadata_ops(connector):
    with pytest.raises(ValueError, match="unresolved 'embed_text'"):
        await connector.execute({
            "collection": "articles", "op": "query",
            "embed_text": "anything",
        })


async def test_search_without_vector_names_the_contract(connector):
    with pytest.raises(ValueError, match="never embeds text"):
        await connector.execute({"collection": "articles", "op": "search"})
