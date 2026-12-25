"""Access-policy enforcement on a local-files connection (the scoped DuckDB family).

Real DuckDB over a real CSV folder: the policy-scoped SELECT the DuckDB driver
composes is folded into arbitrary queries by ``execute_scoped`` and actually
run, so each guarantee is asserted on the rows that come back — a masked value,
a denied column, a subject-bound row filter, and the aggregation threshold.
"""

from __future__ import annotations

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ConnectorRegistry,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
    SupportsAccessPolicy,
)
from datalic_db_core.access_policy_port import ENFORCEMENT_UNSUPPORTED
from datalic_localfiles import LocalFilesConnector

ROWS = [  # id, tenant, city, email, amount
    (1, "acme", "Boulder", "ana@acme.test", 100),
    (2, "acme", "Boulder", "ben@acme.test", 200),
    (3, "acme", "Portland", "cy@acme.test", 300),
    (4, "globex", "Boulder", "di@globex.test", 400),
    (5, "globex", "Burlington", "ed@globex.test", 500),
    (6, "acme", "Boulder", "fa@acme.test", 600),
]
COLUMNS = ["id", "tenant", "city", "email", "amount"]
DB = "sales-folder"
SALES = ObjectRef(database=DB, schema="main", name="sales")


@pytest.fixture()
async def conn(tmp_path):
    root = tmp_path / "drop"
    root.mkdir()
    with open(root / "sales.csv", "w") as f:
        f.write(",".join(COLUMNS) + "\n")
        f.writelines(",".join(str(v) for v in r) + "\n" for r in ROWS)
    (tmp_path / "secret.csv").write_text("token\nhunter2\n")
    c = LocalFilesConnector({"roots": [str(root)], "name": DB})
    await c.connect()
    yield c
    await c.disconnect()


def _policy(**grant) -> AccessPolicy:
    return AccessPolicy(objects={SALES: ObjectPolicy(**grant)})


async def _scoped(c, policy, query, subject=None):
    stmt = c.apply_access_policy(SALES, policy, COLUMNS, subject=subject)
    return await c.execute_scoped(query, {"sales": stmt})


def test_the_files_family_enforces():
    assert isinstance(LocalFilesConnector({"roots": ["/tmp"]}), SupportsAccessPolicy)
    for key in ("files", "objectstore", "s3", "gcs", "azureblob", "iceberg", "delta", "googlesheets"):
        assert key not in ENFORCEMENT_UNSUPPORTED
    ConnectorRegistry.discover()
    assert ConnectorRegistry.enforces_access_policy("files") is True


async def test_masked_column_returns_only_the_masked_value(conn):
    policy = _policy(permission=Permission.READ, mask_columns={"email": MaskStyle.REDACT})
    resp = await _scoped(conn, policy, "SELECT id, email FROM sales ORDER BY id")
    assert [r["email"] for r in resp.rows] == ["***"] * len(ROWS)
    assert "acme.test" not in repr(resp.rows)


async def test_denied_column_never_leaves_the_driver(conn):
    policy = _policy(permission=Permission.READ, deny_columns=frozenset({"email"}))
    resp = await _scoped(conn, policy, "SELECT * FROM sales ORDER BY id")
    assert "email" not in resp.columns
    assert "acme.test" not in repr(resp.rows)
    with pytest.raises(Exception, match='(?i)email'):
        await _scoped(conn, policy, "SELECT email FROM sales")


async def test_row_filter_binds_the_subject(conn):
    policy = _policy(permission=Permission.READ, row_filters=("tenant = :subject",))
    resp = await _scoped(conn, policy, "SELECT SUM(amount) AS total, COUNT(*) AS n FROM sales", subject="globex")
    assert resp.rows == [{"total": 900, "n": 2}]
    with pytest.raises(AccessDenied):
        conn.apply_access_policy(SALES, policy, COLUMNS)  # no subject: fail closed


async def test_aggregation_threshold_hides_small_groups(conn):
    policy = _policy(
        permission=Permission.AGGREGATE,
        allow_columns=frozenset({"city"}),
        min_group_size=2,
    )
    resp = await _scoped(conn, policy, "SELECT city FROM sales ORDER BY city")
    # Boulder has 4 rows; Portland and Burlington have 1 each — suppressed.
    assert resp.rows == [{"city": "Boulder"}]


async def test_a_governed_query_cannot_read_storage_directly(conn, tmp_path):
    policy = _policy(permission=Permission.READ, deny_columns=frozenset({"email"}))
    for query in (
        "SELECT * FROM read_csv('sales.csv')",
        "SELECT * FROM 'sales.csv'",
        "SELECT * FROM '*.csv'",
    ):
        with pytest.raises(AccessDenied, match="reads storage directly"):
            conn.assert_governed_payload(query)
        with pytest.raises(ValueError, match="reads storage directly"):
            await _scoped(conn, policy, query)
    conn.assert_governed_payload("SELECT city, SUM(amount) FROM sales GROUP BY city")
    assert "read_csv" in conn.governed_denied_namespaces


async def test_a_scoped_read_runs_through_execute(conn):
    """The Data grid runs the scoped SELECT itself: its catalog view must exist."""
    policy = _policy(permission=Permission.READ, mask_columns={"email": MaskStyle.LAST4})
    stmt = conn.apply_access_policy(SALES, policy, COLUMNS)
    resp = await conn.execute(stmt)
    assert resp.row_count == len(ROWS)
    assert all(r["email"].startswith("****") for r in resp.rows)
