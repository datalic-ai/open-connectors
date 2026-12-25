"""Unit tests for the Kusto connector with a fake azure-kusto-data client."""

from __future__ import annotations

import json

import pytest

from datalic_kusto import KustoConnector
from datalic_kusto.connector import kusto_type, plain

SCHEMA = {"Databases": {"Shop": {"Tables": {"Logs": {"OrderedColumns": [
    {"Name": "Timestamp", "CslType": "datetime"}, {"Name": "Level", "CslType": "string"},
    {"Name": "LatencyMs", "CslType": "real"}, {"Name": "Props", "CslType": "dynamic"}]}},
    "MaterializedViews": {"ErrorsByHour": {"OrderedColumns": [{"Name": "n", "CslType": "long"}]}}}}}


class Col:
    def __init__(self, name: str, typ: str = "string") -> None:
        self.column_name, self.column_type = name, typ


class Table(list):
    def __init__(self, cols: list[str], rows: list[list]) -> None:
        super().__init__(rows)
        self.columns = [Col(c) for c in cols]


class Resp:
    def __init__(self, cols, rows) -> None:
        self.primary_results = [Table(cols, rows)]


class FakeClient:
    def __init__(self) -> None:
        self.queries: list[str] = []
        self.mgmt: list[str] = []
        self.answers: list[tuple[str, list[str], list[list]]] = []

    def on(self, needle, cols, rows) -> None:
        self.answers.insert(0, (needle, cols, rows))

    def execute_query(self, db, text, props=None):
        self.queries.append(text)
        for needle, cols, rows in self.answers:
            if needle in text:
                return Resp(cols, rows)
        return Resp(["x"], [[1]])

    def execute_mgmt(self, db, text):
        self.mgmt.append(text)
        if text == ".show database schema as json":
            return Resp(["DatabaseSchema"], [[json.dumps(SCHEMA)]])
        return Resp(["BuildVersion", "ProductVersion"], [["1.0", "2026.11"]])


def conn() -> tuple[KustoConnector, FakeClient]:
    f = FakeClient()
    return KustoConnector({}, client=f), f


def test_config_needs_cluster_and_database():
    with pytest.raises(ValueError, match="cluster"):
        KustoConnector({"database": "d"})
    with pytest.raises(ValueError, match="auth"):
        KustoConnector({"cluster": "https://c", "database": "d", "auth": "magic"})


def test_local_cluster_defaults_to_no_sign_in():
    assert KustoConnector({"cluster": "http://localhost:8080", "database": "d"})._auth == "none"
    assert KustoConnector({"cluster": "https://c.kusto.windows.net", "database": "d"})._auth == "azcli"


async def test_list_and_describe():
    c, f = conn()
    tables = await c.list_tables()
    assert [(t["name"], t["table_type"]) for t in tables] == [("Logs", "TABLE"), ("ErrorsByHour", "MATERIALIZED VIEW")]
    d = await c.describe_table("Logs")
    assert [(x.name, x.data_type) for x in d.columns] == [
        ("Timestamp", "datetime"), ("Level", "string"), ("LatencyMs", "float"), ("Props", "json")]
    assert f.mgmt == [".show database schema as json"]  # cached
    assert tables[0]["fully_qualified"] == "Logs"
    assert [c.name for c in (await c.describe_table("'Logs'")).columns][0] == "Timestamp"
    with pytest.raises(ValueError, match="No table"):
        await c.describe_table("Nope")


async def test_execute_caps_and_sorts():
    c, f = conn()
    f.on("Logs", ["Level"], [["a"], ["b"], ["c"]])
    res = await c.execute("Logs | project Level;", max_rows=2, order_by="Level", order_dir="desc")
    assert f.queries[-1] == "Logs | project Level\n| sort by ['Level'] desc\n| take 3"
    assert res.row_count == 2 and res.truncated and res.query_type == "kql"


async def test_write_never_reaches_the_cluster():
    c, f = conn()
    with pytest.raises(PermissionError):
        await c.execute(".drop table Logs")
    assert f.queries == [] and f.mgmt == []


async def test_read_rows_offset():
    c, f = conn()
    f.on("['Logs']", ["Level"], [["a"], ["b"], ["c"]])
    res = await c.read_rows("Logs", limit=2, offset=1)
    assert f.queries[-1] == "['Logs']\n| take 4"
    assert [r["Level"] for r in res.rows] == ["b", "c"]


async def test_count_rows_and_query():
    c, f = conn()
    f.on("| count", ["Count"], [[42]])
    assert await c.count_rows("Logs") == 42
    assert await c.count_query("Logs | where Level == 'x'") == 42
    with pytest.raises(PermissionError):
        await c.count_query(".show tables")


async def test_analyze_column_numeric_and_where_guard():
    c, f = conn()
    f.on("summarize row_count", ["row_count", "non_null", "distinct_count", "min_val", "max_val", "avg_val",
                                 "stddev_val"], [[10, 9, 9, 1.0, 9.0, 5.0, 2.7]])
    f.on("summarize cnt", ["v", "cnt"], [[1.0, 2]])
    env = await c.analyze_column("Logs", "LatencyMs", where_clause="Level == 'ERROR'")
    assert "['Logs'] | where Level == 'ERROR' | summarize" in f.queries[0]
    assert env["null_count"] == 1 and env["mean"] == 5.0 and env["top_values"] == [{"value": 1.0, "count": 2}]
    with pytest.raises(Exception):
        await c.analyze_column("Logs", "LatencyMs", where_clause="true; .drop table Logs")


async def test_analyze_unknown_column_raises():
    c, _ = conn()
    with pytest.raises(ValueError, match="unknown column"):
        await c.analyze_column("Logs", "Nope")


async def test_version():
    c, _ = conn()
    assert await c.get_version() == "Kusto 2026.11"


def test_types_and_values():
    assert kusto_type("long") == "integer" and kusto_type("dynamic") == "json"
    with pytest.raises(ValueError):
        kusto_type("System.Int64")
    assert plain(float("nan")) is None


def test_connector_publishes_its_guard():
    with pytest.raises(ValueError):
        KustoConnector.read_only_guard(".drop table T")
