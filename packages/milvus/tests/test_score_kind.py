"""Score labeling per metric: L2 → distance, IP/COSINE → similarity.

Milvus returns a per-hit "distance" for every metric, but its MEANING flips
with the metric: for L2 lower is closer, for IP/COSINE higher is closer.
Consumers read the label from the response's score_kind attribute and must
never compare scores across metrics.
"""

from __future__ import annotations

import pytest

from tests.conftest import make_articles, make_connector

pytestmark = pytest.mark.asyncio


SEARCH = {
    "collection": "articles", "op": "search",
    "data": [[1.0, 0.0, 0.0, 0.0]], "limit": 2,
}


async def _score_kind_for_metric(metric: str) -> str:
    connector = make_connector([make_articles(metric=metric)])
    resp = await connector.execute(dict(SEARCH))
    return getattr(resp, "score_kind", None)


async def test_l2_is_distance():
    assert await _score_kind_for_metric("L2") == "distance"


async def test_ip_is_similarity():
    assert await _score_kind_for_metric("IP") == "similarity"


async def test_cosine_is_similarity():
    assert await _score_kind_for_metric("COSINE") == "similarity"


async def test_binary_metrics_are_distances():
    assert await _score_kind_for_metric("HAMMING") == "distance"
    assert await _score_kind_for_metric("JACCARD") == "distance"


async def test_unknown_metric_defaults_to_distance():
    """Milvus's own result key is literally "distance" — that is the honest
    default label when the metric is unrecognized."""
    assert await _score_kind_for_metric("FUTURE_METRIC") == "distance"


async def test_non_search_ops_carry_no_score_kind():
    connector = make_connector()
    resp = await connector.execute({"collection": "articles", "op": "count"})
    assert getattr(resp, "score_kind", None) is None
