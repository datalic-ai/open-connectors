"""Opt-in smoke test against an existing Vespa deployment.

Not run on this project's dev machine: the vespaengine/vespa image is larger
than the live-test budget allows, so the suite relies on the fake server.
Skipped unless VESPA_LIVE_URL and VESPA_LIVE_SCHEMA are set (optionally
VESPA_LIVE_TOKEN). Read-only: counts, samples and runs one grouping query on a
schema that is already fed — it seeds nothing.
"""

from __future__ import annotations

import os

import pytest

from datalic_vespa import VespaConnector

URL = os.environ.get("VESPA_LIVE_URL")
SCHEMA = os.environ.get("VESPA_LIVE_SCHEMA")

pytestmark = pytest.mark.skipif(not (URL and SCHEMA),
                                reason="VESPA_LIVE_URL / VESPA_LIVE_SCHEMA not set")


async def test_reads():
    c = VespaConnector({"url": URL, "token": os.environ.get("VESPA_LIVE_TOKEN"),
                        "schemas": [SCHEMA]})
    assert await c.test_connection()
    total = await c.count_rows(SCHEMA)
    assert (await c.sample(SCHEMA, 3)).row_count == min(3, total)
    resp = await c.execute({"yql": f"select * from {SCHEMA} where true limit 0 | "
                                   "all(output(count()))"})
    assert resp.rows[0]["count"] == total
    await c.disconnect()
