"""ClickHouse client calls never overlap.

Symptom that motivated this: parallel schema reads (``describe_table`` for
every table at once) each ran ``clickhouse_driver.Client.execute`` on its own
worker thread against the one shared native connection, and the driver failed
them with "Simultaneous queries on single connection detected".
"""

from __future__ import annotations

import asyncio
import threading
import time

from datalic_clickhouse import ClickHouseConnector


class _OneAtATimeClient:
    """Fails like clickhouse_driver when a second call starts mid-flight."""

    def __init__(self) -> None:
        self._busy = threading.Lock()
        self.calls = 0

    def execute(self, *args, **kwargs):
        if not self._busy.acquire(blocking=False):
            raise RuntimeError("Simultaneous queries on single connection detected")
        try:
            time.sleep(0.02)
            self.calls += 1
            return [("t",)]
        finally:
            self._busy.release()


async def test_parallel_calls_are_serialised_on_the_shared_client():
    conn = ClickHouseConnector({"database": "default"})
    client = _OneAtATimeClient()
    conn._client = client
    await asyncio.gather(*(conn._run(client.execute, "SELECT 1") for _ in range(8)))
    assert client.calls == 8


async def test_an_instance_built_without_init_still_locks():
    conn = ClickHouseConnector.__new__(ClickHouseConnector)
    client = _OneAtATimeClient()
    await asyncio.gather(*(conn._run(client.execute) for _ in range(4)))
    assert client.calls == 4
