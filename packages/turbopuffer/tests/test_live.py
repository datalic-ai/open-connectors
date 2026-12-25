"""Opt-in smoke test against a real turbopuffer namespace (cloud-only service).

Skipped unless TURBOPUFFER_LIVE_API_KEY and TURBOPUFFER_LIVE_NAMESPACE are set
(optionally TURBOPUFFER_LIVE_REGION). Read-only: counts, samples and reads the
schema of a namespace that already exists — it writes nothing.
"""

from __future__ import annotations

import os

import pytest

from datalic_turbopuffer import TurbopufferConnector

KEY = os.environ.get("TURBOPUFFER_LIVE_API_KEY")
NS = os.environ.get("TURBOPUFFER_LIVE_NAMESPACE")

pytestmark = pytest.mark.skipif(not (KEY and NS),
                                reason="TURBOPUFFER_LIVE_API_KEY / TURBOPUFFER_LIVE_NAMESPACE not set")


async def test_reads():
    c = TurbopufferConnector({"api_key": KEY, "namespaces": [NS],
                              "region": os.environ.get("TURBOPUFFER_LIVE_REGION",
                                                       "gcp-us-central1")})
    assert await c.test_connection()
    total = await c.count_rows(NS)
    assert (await c.sample(NS, 3)).row_count == min(3, total)
    assert (await c.describe_table(NS)).columns[0].name == "id"
    await c.disconnect()
