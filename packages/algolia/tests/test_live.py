"""Opt-in live test against a real Algolia application (cloud-only service).

Skipped unless DATALIC_LIVE_ALGOLIA=1, ALGOLIA_LIVE_APP_ID and
ALGOLIA_LIVE_API_KEY (a search-only key) are set. ALGOLIA_LIVE_INDEX defaults
to Algolia's movie sample dataset (``algolia_movie_sample_dataset``). Reads
only; it seeds nothing.

Run: DATALIC_LIVE_ALGOLIA=1 ALGOLIA_LIVE_APP_ID=... ALGOLIA_LIVE_API_KEY=... ../.venv/bin/python -m pytest tests/test_live.py -q
"""

from __future__ import annotations

import os

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_algolia import AlgoliaConnector

APP = os.environ.get("ALGOLIA_LIVE_APP_ID")
KEY = os.environ.get("ALGOLIA_LIVE_API_KEY")
INDEX = os.environ.get("ALGOLIA_LIVE_INDEX", "algolia_movie_sample_dataset")

pytestmark = pytest.mark.skipif(
    not (os.environ.get("DATALIC_LIVE_ALGOLIA") == "1" and APP and KEY),
    reason="DATALIC_LIVE_ALGOLIA=1 / ALGOLIA_LIVE_APP_ID / ALGOLIA_LIVE_API_KEY not set",
)


@pytest.fixture
async def ag():
    c = AlgoliaConnector({"app_id": APP, "api_key": KEY})
    yield c
    await c.disconnect()


async def test_search_only_key_reads(ag):
    assert await ag.test_connection()
    assert INDEX in [t["name"] for t in await ag.list_tables()]
    schema = await ag.describe_table(INDEX)
    assert schema.columns[0].name == "objectID"
    total = await ag.count_rows(INDEX)
    assert total > 0
    sample = await ag.sample(INDEX, 3)
    assert sample.row_count == 3 and sample.total_row_count == total
    page = await ag.read_rows(INDEX, limit=4, offset=10)
    assert page.row_count == 4 and page.truncated is True


async def test_live_search_and_filters(ag):
    if INDEX != "algolia_movie_sample_dataset":
        pytest.skip("movie-specific assertions")
    hits = await ag.execute({"index": INDEX, "query": "star wars", "hitsPerPage": 5,
                             "attributesToRetrieve": ["title"]})
    assert hits.row_count == 5 and all("Star Wars" in r["title"] for r in hits.rows)
    popular = await ag.execute({"index": INDEX, "query": "", "filters": "vote_count > 20000",
                                "hitsPerPage": 10, "attributesToRetrieve": ["title", "vote_count"]})
    assert popular.row_count == 10 and all(r["vote_count"] > 20000 for r in popular.rows)


@pytest.mark.parametrize("query", [
    {"op": "saveObject", "title": "x"},
    {"op": "deleteIndex"},
    {"op": "clearObjects"},
    {"query": "", "analytics": True},
])
async def test_live_writes_refused_before_the_api(ag, query):
    with pytest.raises(ReadOnlyViolationError):
        await ag.execute({**query, "index": INDEX})
    assert ag._client is None  # refused in the guard — no HTTP client was ever opened
