"""Tests for BigQueryPrepNativeMixin.

BigQuery-specific behavior:
  - SELECT preview = run + sample (read is harmless).
  - DML preview = dry_run job (validates + plans without executing).
  - apply uses query_job.num_dml_affected_rows for the row count.

Refs:
  Companion: datalic-ai/datalic-postgresql#5 (parallel wiring)
             datalic-ai/datalic-db-core#42 (driver fan-out tracking)
  Tracking: P2
"""

from __future__ import annotations

import asyncio
import sys
import types
from typing import List, Optional

import pytest

# Stub out google.cloud.bigquery before importing the connector so
# tests don't require the real google-cloud-bigquery install.
if "google" not in sys.modules:
    google = types.ModuleType("google")
    google_cloud = types.ModuleType("google.cloud")
    google_cloud_bigquery = types.ModuleType("google.cloud.bigquery")
    google_oauth2 = types.ModuleType("google.oauth2")
    google_oauth2_service_account = types.ModuleType("google.oauth2.service_account")

    class _StubQueryJobConfig:
        def __init__(self, dry_run=False, use_query_cache=True):
            self.dry_run = dry_run
            self.use_query_cache = use_query_cache

    class _StubBQClient:  # placeholder; real instance is replaced per test
        def __init__(self, *a, **kw):
            pass

    class _StubCredentials:
        @staticmethod
        def from_service_account_info(info):
            return _StubCredentials()

        @staticmethod
        def from_service_account_file(path):
            return _StubCredentials()

    google_cloud_bigquery.Client = _StubBQClient
    google_cloud_bigquery.QueryJobConfig = _StubQueryJobConfig
    google_oauth2_service_account.Credentials = _StubCredentials
    google.cloud = google_cloud
    google_cloud.bigquery = google_cloud_bigquery
    google.oauth2 = google_oauth2
    google_oauth2.service_account = google_oauth2_service_account
    sys.modules["google"] = google
    sys.modules["google.cloud"] = google_cloud
    sys.modules["google.cloud.bigquery"] = google_cloud_bigquery
    sys.modules["google.oauth2"] = google_oauth2
    sys.modules["google.oauth2.service_account"] = google_oauth2_service_account

from datalic_db_core.prep_native import NativeScriptError  # noqa: E402
from datalic_bigquery import BigQueryConnector  # noqa: E402
from datalic_bigquery.prep_native import (  # noqa: E402
    BigQueryPrepNativeMixin,
    _normalize_rowcount,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ---------------------------------------------------------------------
# Stub bigquery.Client + QueryJob for the tests
# ---------------------------------------------------------------------


class _StubRow(dict):
    """BigQuery's Row supports both dict-cast and item access; dict
    subclass is a clean stub."""


class _StubQueryJob:
    def __init__(
        self,
        *,
        rows: Optional[List[_StubRow]] = None,
        num_dml_affected_rows: Optional[int] = None,
        total_bytes_processed: Optional[int] = None,
    ):
        self._rows = rows or []
        self.num_dml_affected_rows = num_dml_affected_rows
        self.total_bytes_processed = total_bytes_processed

    def result(self):
        return iter(self._rows)


class _StubClient:
    def __init__(
        self,
        *,
        query_jobs: Optional[List[_StubQueryJob]] = None,
    ):
        self._jobs = list(query_jobs or [])
        self.queries: List[tuple] = []  # list of (sql, dry_run)

    def query(self, sql: str, job_config=None):
        dry_run = bool(getattr(job_config, "dry_run", False))
        self.queries.append((sql, dry_run))
        if self._jobs:
            return self._jobs.pop(0)
        return _StubQueryJob()


def _make_connector(
    *,
    query_jobs: Optional[List[_StubQueryJob]] = None,
) -> BigQueryConnector:
    c = BigQueryConnector({"project": "p", "dataset": "d"})
    c._client = _StubClient(query_jobs=query_jobs)
    return c


# ---------------------------------------------------------------------
# Mixin composition + Protocol fields
# ---------------------------------------------------------------------


def test_connector_composes_prep_native_mixin():
    assert issubclass(BigQueryConnector, BigQueryPrepNativeMixin)


def test_protocol_fields_set():
    c = BigQueryConnector({"project": "p"})
    assert c.script_language == "sql"
    assert c.supports_native_script is True


def test_methods_defined_on_connector():
    c = BigQueryConnector({"project": "p"})
    assert hasattr(c, "preview_native_script")
    assert hasattr(c, "apply_native_script")
    assert hasattr(c, "install_schema_validators")


# ---------------------------------------------------------------------
# preview_native_script — SELECT runs directly
# ---------------------------------------------------------------------


def test_preview_select_returns_sample_rows():
    rows = [_StubRow({"id": i, "name": f"row{i}"}) for i in range(5)]
    c = _make_connector(query_jobs=[_StubQueryJob(rows=rows)])

    res = _run(c.preview_native_script(
        script="SELECT * FROM `p.d.orders` WHERE total > 100",
    ))

    assert res["statement_type"] == "SELECT"
    # Walker returns the rightmost identifier in fully-qualified
    # `project.dataset.table` references (sqlglot bigquery dialect)
    assert "orders" in res["target_tables"]
    assert len(res["sample_rows"]) == 5
    assert res["sample_rows"][0] == {"id": 0, "name": "row0"}
    # No dry_run for SELECT — the real query ran with sample
    queries = c._client.queries
    assert len(queries) == 1
    assert queries[0][1] is False  # dry_run=False


def test_preview_select_truncates_sample_at_10_rows():
    rows = [_StubRow({"id": i}) for i in range(50)]
    c = _make_connector(query_jobs=[_StubQueryJob(rows=rows)])

    res = _run(c.preview_native_script(script="SELECT * FROM `p.d.orders`"))

    assert len(res["sample_rows"]) == 10
    assert any("truncated" in n for n in res["notes"])


# ---------------------------------------------------------------------
# preview_native_script — DML uses dry_run
# ---------------------------------------------------------------------


def test_preview_update_runs_dry_run_job():
    """BigQuery has no transactional rollback; preview uses a dry-run
    job that validates + plans without executing."""
    c = _make_connector(query_jobs=[
        _StubQueryJob(total_bytes_processed=12_345),
    ])

    res = _run(c.preview_native_script(
        script="UPDATE `p.d.orders` SET status='archived' WHERE id < 100",
    ))

    assert res["statement_type"] == "UPDATE"
    queries = c._client.queries
    assert len(queries) == 1
    # The DML preview ran as dry_run=True — no real execution
    assert queries[0][1] is True
    assert res["rows_affected_estimate"] is None
    assert any(
        "dry-run" in n.lower() or "transactional rollback" in n.lower()
        for n in res["notes"]
    )
    assert any("12,345" in n for n in res["notes"])


def test_preview_delete_runs_dry_run():
    c = _make_connector(query_jobs=[_StubQueryJob()])

    res = _run(c.preview_native_script(
        script="DELETE FROM `p.d.orders` WHERE created_at < '2020-01-01'",
    ))

    assert res["statement_type"] == "DELETE"
    queries = c._client.queries
    assert queries[0][1] is True


# ---------------------------------------------------------------------
# preview_native_script — allowlist enforcement
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "script",
    [
        "DROP TABLE `p.d.orders`",
        "TRUNCATE TABLE `p.d.orders`",
        "GRANT SELECT ON `p.d.orders` TO 'user@example.com'",
        "UPDATE `p.d.orders` SET x=1",                 # no WHERE
        "DELETE FROM `p.d.orders`",                    # no WHERE
        "SELECT 1; DROP TABLE `p.d.orders`;",          # multi-statement
    ],
)
def test_preview_rejects_unsafe_scripts_before_db_call(script: str):
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.preview_native_script(script=script))

    assert c._client.queries == []


# ---------------------------------------------------------------------
# apply_native_script
# ---------------------------------------------------------------------


def test_apply_select_returns_rows_returned():
    rows = [_StubRow({"id": i}) for i in range(3)]
    c = _make_connector(query_jobs=[_StubQueryJob(rows=rows)])

    res = _run(c.apply_native_script(script="SELECT * FROM `p.d.t`"))

    assert res["success"] is True
    assert res["statement_type"] == "SELECT"
    assert res["rows_affected"] == 0
    assert res["rows_returned"] == 3


def test_apply_update_returns_rows_affected_from_num_dml_affected_rows():
    c = _make_connector(query_jobs=[
        _StubQueryJob(num_dml_affected_rows=12),
    ])

    res = _run(c.apply_native_script(
        script="UPDATE `p.d.orders` SET status='x' WHERE id<100",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "UPDATE"
    assert res["rows_affected"] == 12


def test_apply_revalidates_allowlist_independently_of_preview():
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.apply_native_script(script="DROP TABLE `p.d.orders`"))


# ---------------------------------------------------------------------
# install_schema_validators
# ---------------------------------------------------------------------


def test_install_schema_validator_accepts_create_index():
    c = _make_connector(query_jobs=[_StubQueryJob()])

    res = _run(c.install_schema_validators(
        script="CREATE INDEX idx_orders_status ON `p.d.orders`(status)",
    ))

    assert res["success"] is True
    assert res["statement_type"] == "CREATE INDEX"


@pytest.mark.parametrize(
    "script",
    [
        "CREATE TABLE `p.d.x` (id INT64)",
        "DROP TABLE `p.d.orders`",
        "SELECT 1",
        "UPDATE `p.d.orders` SET x=1 WHERE id=1",
    ],
)
def test_install_schema_validator_rejects_outside_allowlist(script: str):
    c = _make_connector()

    with pytest.raises(NativeScriptError):
        _run(c.install_schema_validators(script=script))

    assert c._client.queries == []


# ---------------------------------------------------------------------
# _normalize_rowcount — pure helper
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "rc,expected",
    [
        (5, 5),
        (0, 0),
        (-1, None),
        (None, None),
        ("12", 12),
        ("nope", None),
    ],
)
def test_normalize_rowcount(rc, expected):
    assert _normalize_rowcount(rc) == expected
