"""HiveConnector / SparkConnector against a fake HiveServer2 DB-API."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_hive import CAPABILITIES, HiveConnector, HiveQueryError, SparkConnector
from tests.fakes import FakeConnection, Router

HIVE_DESCRIBE = [
    ("id", "int", ""),
    ("name", "string", "display name"),
    ("amount", "decimal(10,2)", None),
    ("dt", "string", None),
    ("", None, None),
    ("# Partition Information", None, None),
    ("# col_name", "data_type", "comment"),
    ("dt", "string", None),
]
HIVE_FORMATTED = [
    ("id", "int", ""),
    ("", None, None),
    ("# Detailed Table Information", None, None),
    ("Table Parameters:", None, None),
    ("", "numFiles", "2                   "),
    ("", "numRows", "3                   "),
    ("", "totalSize", "864                 "),
]


@pytest.fixture
def router() -> Router:
    return Router()


def make(cls, router: Router, **config):
    made: dict = {}

    def factory(**kwargs):
        made["conn"] = FakeConnection(router, **kwargs)
        return made["conn"]

    conn = cls({"host": "hs2", **config}, connection_factory=factory)
    conn._made = made
    return conn


@pytest.fixture
def hive(router):
    return make(HiveConnector, router, user="reader", schema="sales")


@pytest.fixture
def spark(router):
    return make(SparkConnector, router, user="reader")


# --- connection / config ------------------------------------------------------

async def test_connect_passes_driver_kwargs_and_hive_session_conf(hive, router):
    assert await hive.test_connection() is True
    kw = hive._made["conn"].kwargs
    assert kw["host"] == "hs2" and kw["port"] == 10000 and kw["auth"] == "NONE"
    assert kw["database"] == "sales" and "password" not in kw
    assert kw["configuration"]["hive.resultset.use.unique.column.names"] == "false"
    assert router.sent[0] == "SELECT 1"


def test_ldap_auth_sends_password_kerberos_sends_service_name(router):
    c = make(HiveConnector, router, user="u", password="pw")
    kw = c._thrift_kwargs()
    assert kw["auth"] == "LDAP" and kw["password"] == "pw"
    k = make(HiveConnector, router, auth="kerberos", kerberos_service_name="hs2")._thrift_kwargs()
    assert k["auth"] == "KERBEROS" and k["kerberos_service_name"] == "hs2"


def test_http_transport_uses_scheme_not_sasl(router):
    kw = make(HiveConnector, router, transport_mode="http", use_ssl=True,
              password="pw", ssl_cert="CERT_REQUIRED")._thrift_kwargs()
    assert kw["scheme"] == "https" and "auth" not in kw and kw["ssl_cert"] == "CERT_REQUIRED"


@pytest.mark.parametrize("bad", [{"auth": "OAUTH"}, {"transport_mode": "grpc"},
                                 {"transport": "connect"}])
def test_unknown_config_values_raise(router, bad):
    with pytest.raises(ValueError, match="unknown"):
        make(HiveConnector, router, **bad)


async def test_test_connection_false_on_driver_error(router):
    def boom(**kwargs):
        raise OSError("connection refused")

    c = HiveConnector({"host": "x"}, connection_factory=boom)
    assert await c.test_connection() is False


async def test_disconnect_closes(hive):
    await hive.connect()
    conn = hive._made["conn"]
    await hive.disconnect()
    assert conn.closed is True


async def test_driver_error_is_wrapped_with_message(hive, router):
    router.fail("FROM broken", RuntimeError("TExecuteStatementResp(errorMessage='Table not found: broken')"))
    with pytest.raises(HiveQueryError, match="Table not found: broken"):
        await hive.execute("SELECT * FROM broken")


# --- introspection --------------------------------------------------------------

async def test_catalogs_fall_back_when_show_catalogs_unsupported(hive, spark, router):
    router.fail("SHOW CATALOGS", RuntimeError("ParseException"))
    assert await hive.list_catalogs() == ["hive"]
    assert await spark.list_catalogs() == ["spark_catalog"]


async def test_spark_show_catalogs(spark, router):
    router.on("SHOW CATALOGS", ["catalog"], [("spark_catalog",), ("iceberg",)])
    assert await spark.list_catalogs() == ["iceberg", "spark_catalog"]


async def test_list_schemas(hive, router):
    router.on("SHOW DATABASES", ["database_name"], [("sales",), ("default",)])
    assert await hive.list_schemas() == ["default", "sales"]


async def test_hive_list_tables_marks_views(hive, router):
    router.on("SHOW TABLES IN `sales`", ["tab_name"], [("orders",), ("v_daily",)])
    router.on("SHOW VIEWS IN `sales`", ["tab_name"], [("v_daily",)])
    tables = await hive.list_tables()
    assert tables == [
        {"name": "orders", "schema": "sales", "table_type": "TABLE",
         "fully_qualified": "`sales`.`orders`"},
        {"name": "v_daily", "schema": "sales", "table_type": "VIEW",
         "fully_qualified": "`sales`.`v_daily`"},
    ]


async def test_spark_list_tables_skips_temporary_and_reads_tablename(spark, router):
    router.on("SHOW TABLES IN", ["namespace", "tableName", "isTemporary"],
              [("default", "t1", False), ("", "tmp_view", True)])
    router.on("SHOW VIEWS IN", ["namespace", "viewName", "isTemporary"], [])
    assert [t["name"] for t in await spark.list_tables()] == ["t1"]


async def test_list_views_empty_when_unsupported(hive, router):
    router.fail("SHOW VIEWS", RuntimeError("unsupported"))
    assert await hive.list_views() == []


async def test_describe_table_marks_partitions_and_uses_metastore_stats(hive, router):
    router.on("DESCRIBE `sales`.`orders`", ["col_name", "data_type", "comment"], HIVE_DESCRIBE)
    router.on("DESCRIBE FORMATTED", ["col_name", "data_type", "comment"], HIVE_FORMATTED)
    router.on("SHOW VIEWS", ["tab_name"], [])
    s = await hive.describe_table("orders")
    assert [c.name for c in s.columns] == ["id", "name", "amount", "dt"]
    assert s.columns[3].description == "partition column"
    assert s.columns[1].description == "display name"
    assert s.columns[2].native_type == "decimal(10,2)"
    assert s.row_count == 3 and s.total_size_bytes == 864
    assert not any(q.startswith("SELECT COUNT") for q in router.sent)


async def test_describe_missing_table_raises(hive, router):
    router.on("DESCRIBE `sales`.`nope`", ["col_name", "data_type", "comment"], [])
    with pytest.raises(ValueError, match="table not found"):
        await hive.describe_table("nope")


# --- stats ----------------------------------------------------------------------

async def test_spark_statistics_line_parsed(spark, router):
    router.on("DESCRIBE FORMATTED", ["col_name", "data_type", "comment"],
              [("id", "int", None), ("", "", ""), ("Statistics", "2048 bytes, 7 rows", "")])
    st = await spark.get_table_stats("t1")
    assert st.row_count == 7 and st.total_size_bytes == 2048
    assert st.extra["row_count_source"] == "metastore"


async def test_stats_fall_back_to_count_when_never_computed(hive, router):
    router.on("DESCRIBE FORMATTED", ["col_name", "data_type", "comment"],
              [("", "numRows", "0"), ("", "totalSize", "5000")])
    router.on("SELECT COUNT(*) FROM `sales`.`orders`", ["_c0"], [(12,)])
    st = await hive.get_table_stats("orders")
    assert st.row_count == 12 and st.extra["row_count_source"] == "count"


async def test_database_stats_and_version(spark, router):
    router.on("SELECT version()", ["version()"], [("3.5.1 fd86f85e181",)])
    router.on("SHOW TABLES IN", ["namespace", "tableName", "isTemporary"],
              [("default", "a", False), ("default", "b", False)])
    router.on("SHOW VIEWS IN", ["namespace", "viewName", "isTemporary"], [])
    st = await spark.get_database_stats()
    assert st.version == "Apache Spark 3.5.1" and st.table_count == 2


async def test_version_unknown_when_function_missing(hive, router):
    router.fail("version()", RuntimeError("Invalid function"))
    assert await hive.get_version() == "Apache Hive (unknown version)"


# --- query ----------------------------------------------------------------------

async def test_execute_caps_fetch_and_reports_truncation(hive, router):
    router.on("FROM orders", ["id"], [(1,), (2,), (3,)])
    r = await hive.execute("SELECT id FROM orders", max_rows=2)
    assert r.rows == [{"id": 1}, {"id": 2}] and r.truncated is True
    assert r.database_type == "hive"


async def test_hive_paging_tail_is_limit_offset_comma(hive, router):
    await hive.execute("SELECT id FROM orders;", max_rows=10, order_by="id",
                       order_dir="desc", offset=20)
    assert router.sent[-1] == "SELECT * FROM (SELECT id FROM orders) _q ORDER BY `id` DESC LIMIT 20, 11"


async def test_spark_paging_tail_is_limit_then_offset(spark, router):
    await spark.execute("SELECT id FROM t", max_rows=10, offset=5)
    assert router.sent[-1] == "SELECT * FROM (SELECT id FROM t) _q LIMIT 11 OFFSET 5"


async def test_bad_sort_direction(hive):
    with pytest.raises(ValueError, match="unknown sort direction"):
        await hive.execute("SELECT 1", order_by="a", order_dir="up")


@pytest.mark.parametrize("sql", [
    "INSERT OVERWRITE TABLE t SELECT * FROM s",
    "SELECT TRANSFORM(a) USING 'sh -c id' AS (x) FROM t",
    "SELECT reflect('java.lang.Runtime', 'getRuntime')",
    "SET hive.exec.dynamic.partition=true",
    "SELECT 1; DROP TABLE t",
])
async def test_writes_are_refused_before_anything_is_sent(hive, router, sql):
    with pytest.raises(ReadOnlyViolationError):
        await hive.execute(sql)
    assert router.sent == []


async def test_spark_refuses_file_path_reads(spark, router):
    with pytest.raises(ReadOnlyViolationError):
        await spark.execute("SELECT * FROM parquet.`/etc/secrets`")
    assert router.sent == []


async def test_explain(hive, router):
    router.on("EXPLAIN SELECT", ["Explain"], [("STAGE DEPENDENCIES:",), ("  Stage-0",)])
    r = await hive.explain("SELECT * FROM orders")
    assert r.plan_text == "STAGE DEPENDENCIES:\n  Stage-0"
    with pytest.raises(ValueError, match="EXPLAIN ANALYZE"):
        await hive.explain("SELECT 1", analyze=True)
    with pytest.raises(ReadOnlyViolationError):
        await hive.explain("DROP TABLE orders")


async def test_sample_read_rows_counts(hive, spark, router):
    router.on("SELECT COUNT(*)", ["_c0"], [(9,)])
    await hive.sample("orders", limit=3)
    assert router.sent[-1] == "SELECT * FROM `sales`.`orders` LIMIT 3"
    await hive.read_rows("orders", limit=5, offset=10, order_by="id")
    assert router.sent[-1] == "SELECT * FROM `sales`.`orders` ORDER BY `id` ASC LIMIT 10, 5"
    await spark.read_rows("t", limit=5, offset=10)
    assert router.sent[-1] == "SELECT * FROM `default`.`t` LIMIT 5 OFFSET 10"
    assert await hive.count_rows("orders") == 9
    assert await hive.count_query("SELECT * FROM orders;") == 9
    assert router.sent[-1] == "SELECT COUNT(*) FROM (SELECT * FROM orders) _c"
    with pytest.raises(ReadOnlyViolationError):
        await hive.count_query("LOAD DATA INPATH '/x' INTO TABLE t")


async def test_identifier_with_backtick_is_refused_and_spaces_are_quoted(hive, router):
    with pytest.raises(ValueError, match="forbidden"):
        await hive.sample("we`ird", limit=1)
    await hive.sample("order lines", limit=1)
    assert router.sent[-1] == "SELECT * FROM `sales`.`order lines` LIMIT 1"


# --- analyze_column ---------------------------------------------------------------

async def test_analyze_column_honours_schema_and_dialect_overrides(hive, router):
    router.on("DESCRIBE `other`.`orders`", ["col_name", "data_type", "comment"], HIVE_DESCRIBE)
    router.on("COUNT(*) AS row_count", ["row_count", "non_null_count", "distinct_count",
                                        "min_val", "max_val", "avg_val", "stddev_val"],
              [(10, 8, 3, 1, 9, 4.5, 1.2)])
    router.on("AS value", ["value", "cnt"], [("1", 4), ("9", 3)])
    env = await hive.analyze_column(table="orders", column="id", where_clause="id > 0",
                                    top_n=5, schema="other")
    assert env["row_count"] == 10 and env["null_count"] == 2
    assert env["inferred_type"] == "numeric" and env["stddev"] == 1.2
    assert env["top_values"] == [{"value": "1", "count": 4}, {"value": "9", "count": 3}]
    core = next(q for q in router.sent if "row_count" in q)
    assert "FROM `other`.`orders` WHERE (id > 0)" in core
    assert "STDDEV_SAMP(`id`)" in core and "AVG(CAST(`id` AS DOUBLE))" in core
    topn = next(q for q in router.sent if "AS value" in q)
    assert "CAST(`id` AS STRING)" in topn


async def test_introspect_scope(hive, router):
    router.on("SHOW DATABASES", ["database_name"], [("default",), ("sales",)])
    assert [d["name"] for d in (await hive.introspect_scope())["databases"]] == ["default", "sales"]


def test_capabilities_authoring_and_entry_point():
    from importlib.metadata import distribution

    assert CAPABILITIES.write is False and CAPABILITIES.paging is True
    assert "LIMIT <offset>, <n>" in HiveConnector.authoring_guidance
    assert "OFFSET" in SparkConnector.authoring_guidance
    eps = [(e.name, e.value) for e in distribution("datalic-hive").entry_points
           if e.group == "datalic.connectors"]
    assert eps == [("hive", "datalic_hive:HiveConnector")]
    assert issubclass(SparkConnector, HiveConnector)
    assert SparkConnector.database_type == "spark"
