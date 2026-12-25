"""Tests for BigQuery write-back (stubbed bigquery.Client)."""

from __future__ import annotations

import asyncio
import sys
import types

import pytest

from datalic_bigquery.writeback import BigQueryWriteMixin, WriteTargetSpec


# Inject a fake google.api_core.exceptions.NotFound so the writeback import works
if "google.api_core.exceptions" not in sys.modules:
    class _NotFound(Exception): ...
    mod = types.ModuleType("google.api_core.exceptions")
    mod.NotFound = _NotFound  # type: ignore[attr-defined]
    ac = types.ModuleType("google.api_core")
    ac.exceptions = mod  # type: ignore[attr-defined]
    g = sys.modules.setdefault("google", types.ModuleType("google"))
    sys.modules["google.api_core"] = ac
    sys.modules["google.api_core.exceptions"] = mod


from google.api_core.exceptions import NotFound  # noqa: E402


def run(coro):
    return asyncio.run(coro)


class StubJob:
    def result(self):
        pass


class StubClient:
    def __init__(self, existing=False):
        self.queries: list[str] = []
        self.inserted: list = []
        self.existing = existing

    def get_table(self, ref):
        if self.existing:
            return {"ref": ref}
        raise NotFound(f"Not found: {ref}")

    def query(self, sql):
        self.queries.append(sql)
        if "RENAME TO" in sql or "DROP TABLE" in sql:
            self.existing = False
        if sql.startswith("CREATE TABLE"):
            self.existing = True
        return StubJob()

    def insert_rows_json(self, ref, rows):
        self.inserted.extend(rows)
        return []  # no errors


class Harness(BigQueryWriteMixin):
    def __init__(self, existing=False):
        self._client = StubClient(existing)


class TestBigQueryWriteBack:
    def test_supports(self):
        assert Harness().supports_write() == {"new", "replace", "in_place"}

    def test_new_create_and_insert(self):
        h = Harness()
        target = WriteTargetSpec(
            schema="mydataset", table="orders",
            columns=(("id", "integer"), ("name", "string")),
        )
        res = run(h.write_new(target, [{"id": 1, "name": "A"}]))
        assert res.rows_written == 1
        create = next(q for q in h._client.queries if q.startswith("CREATE TABLE"))
        assert "INT64" in create
        assert "STRING" in create
        assert h._client.inserted == [{"id": 1, "name": "A"}]

    def test_new_requires_dataset(self):
        h = Harness()
        with pytest.raises(ValueError, match="target.schema"):
            run(h.write_new(
                WriteTargetSpec(table="t", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_new_existing_fails(self):
        h = Harness(existing=True)
        with pytest.raises(ValueError, match="already exists"):
            run(h.write_new(
                WriteTargetSpec(schema="d", table="orders", columns=(("id", "integer"),)),
                [{"id": 1}],
            ))

    def test_replace_rename(self):
        h = Harness(existing=True)
        res = run(h.write_replace(
            WriteTargetSpec(schema="d", table="orders", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup is not None
        assert any("RENAME TO" in q for q in h._client.queries)

    def test_in_place_snapshots_and_truncates(self):
        h = Harness(existing=True)
        res = run(h.write_in_place(
            WriteTargetSpec(schema="d", table="orders", columns=(("id", "integer"),)),
            [{"id": 1}],
        ))
        assert res.backup.extra.get("mode") == "snapshot"
        qs = h._client.queries
        snap = next(i for i, s in enumerate(qs) if "AS SELECT" in s)
        trunc = next(i for i, s in enumerate(qs) if "TRUNCATE" in s)
        assert snap < trunc

    def test_requires_columns(self):
        with pytest.raises(ValueError, match="target.columns"):
            run(Harness().write_new(
                WriteTargetSpec(schema="d", table="t"), []
            ))

    def test_connector_inherits_mixin(self):
        from datalic_bigquery import BigQueryConnector
        assert issubclass(BigQueryConnector, BigQueryWriteMixin)
