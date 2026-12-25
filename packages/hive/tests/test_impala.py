"""ImpalaConnector: the Hive flow with Impala's port, auth default, paging and version string."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_hive import ImpalaConnector
from datalic_hive.read_guard import enforce_hive_read_only
from tests.fakes import FakeConnection, Router


@pytest.fixture
def router() -> Router:
    return Router()


def make(router: Router, **config) -> ImpalaConnector:
    made: dict = {}

    def factory(**kwargs):
        made["conn"] = FakeConnection(router, **kwargs)
        return made["conn"]

    conn = ImpalaConnector({"host": "impalad", **config}, connection_factory=factory)
    conn._made = made
    return conn


async def test_defaults_port_21050_and_nosasl(router):
    c = make(router, schema="shop")
    await c.connect()
    kw = c._made["conn"].kwargs
    assert kw["port"] == 21050 and kw["auth"] == "NOSASL" and kw["configuration"] == {}


async def test_password_means_ldap(router):
    c = make(router, user="u", password="p")
    await c.connect()
    assert c._made["conn"].kwargs["auth"] == "LDAP"


async def test_offset_paging_adds_an_order_by(router):
    """Impala refuses OFFSET without ORDER BY ("ORDER BY expression required"), so grid
    paging past the first page failed; paging now orders by the first column."""
    c = make(router, schema="shop")
    await c.read_rows("orders", limit=10, offset=20)
    assert router.sent[-1] == "SELECT * FROM `shop`.`orders` ORDER BY 1 LIMIT 10 OFFSET 20"
    await c.read_rows("orders", limit=10, offset=20, order_by="id", order_dir="desc")
    assert router.sent[-1] == "SELECT * FROM `shop`.`orders` ORDER BY `id` DESC LIMIT 10 OFFSET 20"
    await c.execute("SELECT * FROM shop.orders", max_rows=5, offset=5)
    assert router.sent[-1] == "SELECT * FROM (SELECT * FROM shop.orders) _q ORDER BY 1 LIMIT 6 OFFSET 5"


async def test_version_string(router):
    router.on("version()", ["_c0"], [("impalad version 4.4.1-RELEASE RELEASE (build abc)",)])
    assert await make(router).get_version() == "Apache Impala 4.4.1-RELEASE"


async def test_writes_refused_before_the_server(router):
    c = make(router)
    for bad in ("INSERT INTO t VALUES (1)", "COMPUTE STATS t", "INVALIDATE METADATA t", "REFRESH t",
                "SET MEM_LIMIT=1g", "LOAD DATA INPATH '/x' INTO TABLE t", "UPSERT INTO t VALUES (1)"):
        with pytest.raises(ReadOnlyViolationError):
            await c.execute(bad)
    assert router.sent == []


def test_guard_parses_impala_as_hiveql():
    enforce_hive_read_only("SELECT `region`, COUNT(*) FROM shop.orders GROUP BY 1 ORDER BY 2 DESC LIMIT 5",
                           dialect="impala")


def test_authoring_note_is_impala_specific():
    assert "OFFSET" in ImpalaConnector.authoring_guidance and "Impala" in ImpalaConnector.authoring_guidance


async def test_lost_session_reconnects_once(router):
    """After an impalad restart every call failed with "TSocket read 0 bytes" until the app was
    restarted: the dead HiveServer2 session was kept. A lost session is now reopened once."""
    c = make(router, schema="shop")
    await c.connect()
    first = c._made["conn"]
    calls = {"n": 0}
    real = c._thrift_run

    def flaky(sql, limit):
        calls["n"] += 1
        if calls["n"] == 1:
            raise EOFError("TSocket read 0 bytes")
        return real(sql, limit)

    c._thrift_run = flaky
    cols, rows = await c._run("SELECT 1")
    assert rows and c._made["conn"] is not first and first.closed


async def test_query_errors_do_not_reconnect(router):
    from datalic_hive import HiveQueryError

    router.fail("bad", RuntimeError("AnalysisException: Could not resolve table reference"))
    c = make(router)
    await c.connect()
    first = c._made["conn"]
    with pytest.raises(HiveQueryError):
        await c._run("SELECT * FROM bad")
    assert c._made["conn"] is first
