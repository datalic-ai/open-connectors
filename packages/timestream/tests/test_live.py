"""Live test against a real Amazon Timestream for LiveAnalytics account (opt-in).

There is no local Timestream emulator. Run only with ``TIMESTREAM_LIVE=1`` and
AWS credentials for a read-only user; ``TIMESTREAM_LIVE_REGION`` /
``TIMESTREAM_LIVE_DATABASE`` / ``TIMESTREAM_LIVE_TABLE`` name an existing table.
"""

from __future__ import annotations

import os

import pytest

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(os.environ.get("TIMESTREAM_LIVE") != "1",
                       reason="live Timestream test; needs an AWS account (TIMESTREAM_LIVE=1)"),
]


async def test_reads_a_real_table():
    from datalic_timestream import TimestreamConnector

    db, table = os.environ["TIMESTREAM_LIVE_DATABASE"], os.environ["TIMESTREAM_LIVE_TABLE"]
    c = TimestreamConnector({"region": os.environ.get("TIMESTREAM_LIVE_REGION", "us-east-1"), "database": db})
    assert await c.test_connection()
    assert table in [t["name"] for t in await c.list_tables()]
    assert (await c.describe_table(table)).columns
    res = await c.read_rows(table, limit=5)
    assert res.row_count <= 5
    with pytest.raises(PermissionError):
        await c.execute(f"UNLOAD (SELECT * FROM \"{db}\".\"{table}\") TO 's3://x/' WITH (format = 'CSV')")
