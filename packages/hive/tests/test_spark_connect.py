"""SparkConnector over Spark Connect (``transport: connect``) with a fake session.

pyspark is an optional ~300 MB extra, so these tests inject a fake
``SparkSession`` factory and assert on the URL and statements it receives.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_hive import HiveQueryError, SparkConnector
from tests.fakes import FakeSparkSession, Router


def make(router: Router, **config) -> SparkConnector:
    made: dict = {}

    def factory(url: str):
        made["session"] = FakeSparkSession(router, url)
        return made["session"]

    c = SparkConnector({"host": "spark", "transport": "connect", **config},
                       session_factory=factory)
    c._made = made
    return c


def test_connect_url_defaults_port_and_carries_token_user_tls():
    r = Router()
    assert make(r).connect_url() == "sc://spark:15002"
    url = make(r, user="reader", token="t0k").connect_url()
    assert url == "sc://spark:15002/;use_ssl=true;token=t0k;user_id=reader"


async def test_connect_sets_database_and_runs_queries_with_limit(tmp_path):
    r = Router()
    r.on("FROM t", ["a"], [(1,), (2,), (3,)])
    c = make(r, schema="analytics")
    res = await c.execute("SELECT a FROM t", max_rows=2)
    assert c._made["session"].catalog.current == "analytics"
    assert res.rows == [{"a": 1}, {"a": 2}] and res.truncated is True
    assert r.sent == ["SELECT 1", "SELECT a FROM t"]


async def test_connect_guard_runs_before_session_is_used():
    r = Router()
    c = make(r)
    with pytest.raises(ReadOnlyViolationError):
        await c.execute("CACHE TABLE t")
    assert r.sent == []


async def test_disconnect_stops_session():
    r = Router()
    c = make(r)
    await c.connect()
    session = c._made["session"]
    await c.disconnect()
    assert session.stopped is True


async def test_missing_pyspark_gives_install_hint(monkeypatch):
    import builtins

    real_import = builtins.__import__

    def no_pyspark(name, *args, **kwargs):
        if name.startswith("pyspark"):
            raise ImportError("No module named 'pyspark'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_pyspark)
    c = SparkConnector({"host": "spark", "transport": "connect"})
    with pytest.raises(HiveQueryError, match="spark-connect"):
        await c.connect()
