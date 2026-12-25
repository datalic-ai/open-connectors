"""The engine and SDK exec-instruction vocabulary.

This is the single definition of which exec tool + payload key each
dialect uses. The engine (emit side) and the SDK executor (route side)
both import it. These tests pin the routing so a dialect can never be
added on one side and forgotten on the other.
"""

from __future__ import annotations

import pytest

from datalic_db_core.enums import (
    DATABASE_QUERY_LANGUAGE,
    DatabaseType,
    QueryLanguage,
)
from datalic_db_core.exec_vocabulary import (
    NATIVE_DIALECTS,
    NATIVE_EXEC_TOOL_BY_TYPE,
    NATIVE_PAYLOAD_KEY,
    SQL_DIALECTS,
    SQL_EXEC_TOOLS,
    SQL_EXEC_TOOL,
    SQL_PAYLOAD_KEY,
    exec_vocabulary,
)


def test_sql_family_routes_through_the_generic_sql_tool():
    for dialect in ["postgresql", "mysql", "sqlite", "duckdb", "bigquery",
                    "snowflake", "redshift", "databricks", "oracle",
                    "sqlserver", "clickhouse", "trino", "athena"]:
        tool, key = exec_vocabulary(dialect)
        assert (tool, key) == (SQL_EXEC_TOOL, SQL_PAYLOAD_KEY), dialect


def test_pg_wire_compatibles_route_as_sql():
    """CockroachDB / Timescale / Supabase / Neon report their own dialect
    string but speak SQL — they must not raise the way a bare 12-item
    hardcoded set would."""
    for dialect in ["cockroachdb", "timescaledb", "supabase", "neon"]:
        tool, key = exec_vocabulary(dialect)
        assert (tool, key) == (SQL_EXEC_TOOL, SQL_PAYLOAD_KEY), dialect


def test_mariadb_routes_as_sql():
    assert exec_vocabulary("mariadb") == (SQL_EXEC_TOOL, SQL_PAYLOAD_KEY)


def test_native_dialects_carry_query_under_the_native_key():
    for dialect in ["mongodb", "neo4j", "elasticsearch", "opensearch",
                    "redis", "dynamodb", "influxdb"]:
        tool, key = exec_vocabulary(dialect)
        assert key == NATIVE_PAYLOAD_KEY
        assert tool.startswith("exec_")


def test_mongo_and_redis_compatibles_reuse_their_protocol_tool():
    assert exec_vocabulary("documentdb") == ("exec_mongo", NATIVE_PAYLOAD_KEY)
    assert exec_vocabulary("valkey") == ("exec_redis", NATIVE_PAYLOAD_KEY)


def test_vector_stores_have_a_native_exec_tool():
    for dialect, tool in [("pinecone", "exec_pinecone"),
                          ("chroma", "exec_chroma"),
                          ("qdrant", "exec_qdrant"),
                          ("weaviate", "exec_weaviate"),
                          ("milvus", "exec_milvus")]:
        assert exec_vocabulary(dialect) == (tool, NATIVE_PAYLOAD_KEY)


def test_unknown_dialect_raises():
    with pytest.raises(ValueError):
        exec_vocabulary("no-such-db")


def test_known_type_without_an_exec_tool_raises_clearly(monkeypatch):
    """A known non-SQL database type with no exec tool wired must make the
    dispatch raise, not fall through to a tool the SDK would refuse."""
    import sys

    ev = sys.modules["datalic_db_core.exec_vocabulary"]

    assert DATABASE_QUERY_LANGUAGE[DatabaseType.FIRESTORE] != QueryLanguage.SQL
    trimmed = {t: v for t, v in NATIVE_EXEC_TOOL_BY_TYPE.items() if t is not DatabaseType.FIRESTORE}
    monkeypatch.setattr(ev, "NATIVE_EXEC_TOOL_BY_TYPE", trimmed)
    with pytest.raises(ValueError):
        exec_vocabulary("firestore")


def test_every_database_type_has_an_exec_route():
    """Every enum member resolves: SQL dialects through the generic tool, every
    other one through its own (or its family's) native tool. A new non-SQL
    connector added to the enum without a tool fails here, not at runtime."""
    unrouted = [
        t.value for t in DatabaseType
        if DATABASE_QUERY_LANGUAGE.get(t) != QueryLanguage.SQL
        and t not in NATIVE_EXEC_TOOL_BY_TYPE
    ]
    assert unrouted == []


@pytest.mark.parametrize("wrapper,family_tool", [
    ("dragonfly", "exec_redis"), ("keydb", "exec_redis"),
    ("memgraph", "exec_neo4j"), ("scylladb", "exec_cassandra"),
])
def test_wrapper_keys_reuse_their_family_tool(wrapper, family_tool):
    assert exec_vocabulary(wrapper) == (family_tool, NATIVE_PAYLOAD_KEY)


@pytest.mark.parametrize("dialect", [
    "tidb", "planetscale", "starrocks", "doris", "aurora-mysql", "yugabytedb",
    "greenplum", "alloydb", "aurora-postgres", "synapse", "fabric", "motherduck",
    "saphana", "db2", "teradata", "vertica", "exasol", "firebird", "informix",
    "druid", "pinot", "dremio", "hive", "spark", "firebolt", "questdb", "tdengine",
    "files", "objectstore", "s3", "gcs", "azureblob", "iceberg", "delta", "googlesheets",
])
def test_new_sql_dialects_route_through_the_generic_sql_tool(dialect):
    assert exec_vocabulary(dialect) == (SQL_EXEC_TOOL, SQL_PAYLOAD_KEY)


@pytest.mark.parametrize("dialect,tool", [
    ("cassandra", "exec_cassandra"), ("cosmosdb", "exec_cosmosdb"),
    ("couchbase", "exec_couchbase"), ("couchdb", "exec_couchdb"),
    ("ravendb", "exec_ravendb"), ("firestore", "exec_firestore"),
    ("bigtable", "exec_bigtable"), ("hbase", "exec_hbase"),
    ("aerospike", "exec_aerospike"), ("azuretable", "exec_azuretable"),
    ("neptune", "exec_neptune"), ("arangodb", "exec_arangodb"),
    ("solr", "exec_solr"), ("meilisearch", "exec_meilisearch"),
    ("typesense", "exec_typesense"), ("algolia", "exec_algolia"),
    ("vespa", "exec_vespa"), ("lancedb", "exec_lancedb"),
    ("turbopuffer", "exec_turbopuffer"), ("prometheus", "exec_prometheus"),
    ("victoriametrics", "exec_victoriametrics"), ("kdb", "exec_kdb"),
    ("kusto", "exec_kusto"), ("ksqldb", "exec_ksqldb"),
])
def test_new_native_dialects_have_their_own_tool(dialect, tool):
    assert exec_vocabulary(dialect) == (tool, NATIVE_PAYLOAD_KEY)


def test_cosmos_sql_is_not_routed_as_ansi_sql():
    """Cosmos DB's SELECT is a JSON-document language over one container
    alias, not ANSI SQL: routing it through the generic SQL tool would send it
    through the SQL-family governed path (CTE shadowing), which cannot parse
    it. It runs through the connector's own exec tool."""
    assert DATABASE_QUERY_LANGUAGE[DatabaseType.COSMOSDB] == QueryLanguage.COSMOS_SQL
    assert "cosmosdb" not in SQL_DIALECTS


def test_questdb_and_tdengine_tools_route_as_sql():
    assert {"exec_questdb", "exec_tdengine"} <= SQL_EXEC_TOOLS


def test_sql_dialects_set_is_derived_from_the_language_map():
    expected = {t.value for t in DatabaseType
                if DATABASE_QUERY_LANGUAGE.get(t) == QueryLanguage.SQL}
    assert set(SQL_DIALECTS) == expected
    # duckdb regression: it must be present (a hand-maintained enum once
    # omitted it while the routing sets listed it).
    assert "duckdb" in SQL_DIALECTS


def test_native_dialects_match_the_tool_map():
    assert set(NATIVE_DIALECTS) == {t.value for t in NATIVE_EXEC_TOOL_BY_TYPE}


def test_authoring_guidance_is_the_bare_name_note_for_sql_dialects():
    """SQL-family governed execution shadows scoped objects in a CTE and rejects
    a schema-qualified reference — the generator's per-dialect note (which the
    engine injects, so its shared prompt stays dialect-agnostic) says so."""
    from datalic_db_core.exec_vocabulary import authoring_guidance

    for dialect in ("postgresql", "duckdb", "mysql", "snowflake"):
        note = authoring_guidance(dialect)
        assert note and "unqualified" in note.lower()


def test_authoring_guidance_is_none_for_unknown_dialects_and_silent_connectors():
    from datalic_db_core.exec_vocabulary import authoring_guidance

    class _Silent:
        pass

    assert authoring_guidance("neo4j", connector=_Silent) is None
    assert authoring_guidance("no-such-db") is None    # unknown: never raises
    assert authoring_guidance("") is None


def test_non_sql_authoring_guidance_comes_from_the_connector():
    """db-core owns no non-SQL dialect text: for Mongo / Elasticsearch it
    returns whatever the connector declares. Symptom that motivated this: with
    no note for those dialects, the query author wrote mongo-shell syntax
    (``db.getCollection(...)``) that the connector cannot parse."""
    from datalic_db_core.exec_vocabulary import authoring_guidance

    class _Driver:
        authoring_guidance = "one JSON object: {collection, pipeline}"

    assert authoring_guidance("mongodb", connector=_Driver) == _Driver.authoring_guidance
    assert authoring_guidance("elasticsearch", connector=_Driver()) == _Driver.authoring_guidance
    # A SQL dialect keeps the shared note even if a connector is passed.
    assert "unqualified" in authoring_guidance("postgresql", connector=_Driver).lower()


def test_sql_authoring_guidance_combines_the_connector_note_with_the_shared_note():
    """A SQL dialect with its own syntax rules (Db2, Teradata, Druid, the files
    connectors, ...) declares them on its connector. Symptom that motivated
    this: the shared bare-name note replaced the connector's note entirely, so
    the query author never saw, e.g., Teradata's TOP-instead-of-LIMIT rule."""
    from datalic_db_core.exec_vocabulary import authoring_guidance

    class _Driver:
        authoring_guidance = "  Use TOP <n>, never LIMIT.  "

    note = authoring_guidance("teradata", connector=_Driver)
    assert note.startswith("Use TOP <n>, never LIMIT.")
    assert "unqualified" in note.lower()

    class _Silent:
        pass

    assert "never LIMIT" not in authoring_guidance("teradata", connector=_Silent)


def test_authoring_guidance_looks_up_the_registered_connector(monkeypatch):
    from datalic_db_core.exec_vocabulary import authoring_guidance
    from datalic_db_core.registry import ConnectorRegistry

    class _Driver:
        authoring_guidance = "registered note"

    monkeypatch.setattr(
        ConnectorRegistry, "get",
        classmethod(lambda cls, t: _Driver if t == "opensearch" else None),
    )
    assert authoring_guidance("opensearch") == "registered note"
    assert authoring_guidance("mongodb") is None   # no driver installed


def test_query_aggregates_defaults_true_and_reads_the_connector_flag():
    """A store whose query language can only list items says so with
    ``query_aggregates = False``; the engine then computes counts itself instead
    of showing the listing as the answer (DynamoDB "orders per status" came back
    as raw items marked Verified)."""
    from datalic_db_core.exec_vocabulary import query_aggregates

    class _Lister:
        query_aggregates = False

    class _Silent:
        pass

    assert query_aggregates("dynamodb", connector=_Lister) is False
    assert query_aggregates("neo4j", connector=_Silent) is True
    assert query_aggregates("no-such-db") is True      # unknown: never raises
    assert query_aggregates("") is True


def test_the_exec_signature_carries_the_all_rows_key():
    from datalic_db_core import ALL_ROWS_KEY, signature_for

    props = signature_for("exec_sql").input_schema["properties"]
    assert props[ALL_ROWS_KEY] == {"type": "boolean"}
    assert ALL_ROWS_KEY not in signature_for("exec_sql").required


def test_column_roles_vocabulary():
    from datalic_db_core import COLUMN_ROLES, ColumnInfo

    assert COLUMN_ROLES == ("searchable", "filterable", "facetable")
    assert ColumnInfo(name="x").roles is None


def test_spanner_timestream_impala_route_as_sql():
    """The three SQL engines added with Kusto and ksqlDB use the generic SQL tool."""
    for dialect in ("spanner", "timestream", "impala"):
        assert dialect in SQL_DIALECTS
        assert exec_vocabulary(dialect) == (SQL_EXEC_TOOL, SQL_PAYLOAD_KEY)


def test_kql_and_ksql_are_not_routed_as_sql():
    """KQL is a pipe language and ksqlDB push queries do not parse as ANSI SQL:
    both must reach their connector's own exec tool and read guard."""
    assert DATABASE_QUERY_LANGUAGE[DatabaseType.KUSTO] == QueryLanguage.KQL
    assert DATABASE_QUERY_LANGUAGE[DatabaseType.KSQLDB] == QueryLanguage.KSQL
    assert "kusto" not in SQL_DIALECTS and "ksqldb" not in SQL_DIALECTS
