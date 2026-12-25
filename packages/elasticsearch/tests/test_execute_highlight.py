"""``execute`` keeps search highlights.

Symptom that motivated this: a search body with ``"highlight"`` returned the
matched fragments beside ``_source``, and ``execute`` built each row from
``_source`` only, so the fragments were dropped and a search result could
not show why a document matched.
"""

from __future__ import annotations

from typing import Any

from datalic_elasticsearch.connector import ElasticsearchConnector


class _FakeClient:
    def __init__(self, response: dict[str, Any]) -> None:
        self.response = response

    async def search(self, index: str, body: dict[str, Any]) -> dict[str, Any]:
        return self.response


async def test_highlight_fragments_come_back_on_each_row():
    conn = ElasticsearchConnector({"host": "localhost"})
    conn._client = _FakeClient({"hits": {"total": {"value": 2}, "hits": [
        {"_id": "1", "_index": "docs", "_score": 2.0, "_source": {"title": "a b"},
         "highlight": {"title": ["a <em>b</em>"]}},
        {"_id": "2", "_index": "docs", "_score": 1.0, "_source": {"title": "c"}},
    ]}})
    res = await conn.execute({
        "index": "docs", "query": {"match": {"title": "b"}},
        "highlight": {"fields": {"title": {}}},
    })
    assert res.rows[0]["_highlight"] == {"title": ["a <em>b</em>"]}
    assert "_highlight" in res.columns
    assert "_highlight" not in res.rows[1]
