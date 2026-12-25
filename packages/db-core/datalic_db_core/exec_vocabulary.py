"""The engine and SDK exec-instruction vocabulary — defined once, here.

Two processes speak this vocabulary across a wire and cannot share it by
any other import:

  * the **engine** (query generator) names the exec tool it wants run and
    puts the query under a payload key;
  * the **SDK executor** (driver side) routes an incoming instruction by
    that tool name and dialect, and reads the payload back out.

Both sides depend on ``datalic-db-core`` (the SDK directly; the engine
through another package), so this is
the one place the tokens live. Each side imports from here instead of
re-declaring the sets — the failure mode this prevents is a dialect
added on one side and forgotten on the other, which silently breaks that
database.

Routing rule:

  * **SQL-family** dialects (every :class:`DatabaseType` whose
    :data:`DATABASE_QUERY_LANGUAGE` is ``SQL``) run through the generic
    :data:`SQL_EXEC_TOOL` with the statement under :data:`SQL_PAYLOAD_KEY`.
    The set is DERIVED from the query-language map, so a new SQL dialect
    added to the enum is covered automatically — no second edit here.
  * **Non-SQL** dialects each have their own native exec tool
    (:data:`NATIVE_EXEC_TOOL_BY_TYPE`) and carry the dialect-native
    payload (aggregation pipeline, search DSL, command, vector-search
    document, …) under :data:`NATIVE_PAYLOAD_KEY`.

Alias/compatible engines resolve through the enum: CockroachDB,
TimescaleDB, Supabase, and Neon are ``SQL`` in the query-language map so
they route as SQL without a special case; DocumentDB speaks the Mongo
aggregation pipeline (``exec_mongo``) and Valkey speaks Redis commands
(``exec_redis``), so they point at those tools.
"""

from __future__ import annotations

from typing import Any, Optional, Tuple

from datalic_db_core.enums import (
    DATABASE_QUERY_LANGUAGE,
    DatabaseType,
    QueryLanguage,
)

# ── Catalog + exec tool tokens and payload keys ──────────────────────
LIST_TABLES_TOOL = "list_tables"
DESCRIBE_TABLE_TOOL = "describe_table"

SQL_EXEC_TOOL = "exec_sql"  # generic SQL exec — covers the whole SQL family
SQL_PAYLOAD_KEY = "sql"
NATIVE_PAYLOAD_KEY = "query"

# Per-dialect native exec tool (non-SQL families only). SQL-family types
# all share SQL_EXEC_TOOL and are intentionally absent here. Mongo- and
# Redis-compatible engines (DocumentDB, Valkey) reuse the tool of the
# engine whose protocol they speak.
NATIVE_EXEC_TOOL_BY_TYPE: dict[DatabaseType, str] = {
    DatabaseType.MONGODB: "exec_mongo",
    DatabaseType.DOCUMENTDB: "exec_mongo",
    DatabaseType.NEO4J: "exec_neo4j",
    DatabaseType.ELASTICSEARCH: "exec_elasticsearch",
    DatabaseType.OPENSEARCH: "exec_opensearch",
    DatabaseType.REDIS: "exec_redis",
    DatabaseType.VALKEY: "exec_redis",
    DatabaseType.DYNAMODB: "exec_dynamodb",
    DatabaseType.INFLUXDB: "exec_influxdb",
    DatabaseType.PINECONE: "exec_pinecone",
    DatabaseType.WEAVIATE: "exec_weaviate",
    DatabaseType.QDRANT: "exec_qdrant",
    DatabaseType.MILVUS: "exec_milvus",
    DatabaseType.CHROMA: "exec_chroma",
    # Wire-compatible wrapper keys reuse their family's tool.
    DatabaseType.DRAGONFLY: "exec_redis",
    DatabaseType.KEYDB: "exec_redis",
    DatabaseType.MEMGRAPH: "exec_neo4j",
    DatabaseType.SCYLLADB: "exec_cassandra",
    # Document / wide-column / key-value
    DatabaseType.CASSANDRA: "exec_cassandra",
    DatabaseType.COSMOSDB: "exec_cosmosdb",
    DatabaseType.COUCHBASE: "exec_couchbase",
    DatabaseType.COUCHDB: "exec_couchdb",
    DatabaseType.RAVENDB: "exec_ravendb",
    DatabaseType.FIRESTORE: "exec_firestore",
    DatabaseType.BIGTABLE: "exec_bigtable",
    DatabaseType.HBASE: "exec_hbase",
    DatabaseType.AEROSPIKE: "exec_aerospike",
    DatabaseType.AZURETABLE: "exec_azuretable",
    # Graph
    DatabaseType.NEPTUNE: "exec_neptune",
    DatabaseType.ARANGODB: "exec_arangodb",
    # Search
    DatabaseType.SOLR: "exec_solr",
    DatabaseType.MEILISEARCH: "exec_meilisearch",
    DatabaseType.TYPESENSE: "exec_typesense",
    DatabaseType.ALGOLIA: "exec_algolia",
    DatabaseType.VESPA: "exec_vespa",
    # Vector
    DatabaseType.LANCEDB: "exec_lancedb",
    DatabaseType.TURBOPUFFER: "exec_turbopuffer",
    # Metrics / time series
    DatabaseType.PROMETHEUS: "exec_prometheus",
    DatabaseType.VICTORIAMETRICS: "exec_victoriametrics",
    DatabaseType.KDB: "exec_kdb",
    DatabaseType.KUSTO: "exec_kusto",
    DatabaseType.KSQLDB: "exec_ksqldb",
}

# Extra SQL tool names the engine may emit for a specific SQL dialect (the
# agent path can name a dialect-scoped tool instead of the generic one).
# The generic SQL_EXEC_TOOL plus these all route as SQL. Tool names are
# not always the enum value (e.g. "exec_postgres", not "exec_postgresql"),
# so they are listed explicitly rather than derived.
_PER_DIALECT_SQL_TOOLS = frozenset({
    "exec_postgres",
    "exec_mysql",
    "exec_sqlite",
    "exec_duckdb",
    "exec_bigquery",
    "exec_snowflake",
    "exec_redshift",
    "exec_databricks",
    "exec_oracle",
    "exec_sqlserver",
    "exec_clickhouse",
    "exec_trino",
    # SQL dialects whose package ships its own exec tool because the shared
    # AST guard cannot parse their time-series extensions.
    "exec_questdb",
    "exec_tdengine",
})


def _is_sql(db_type: DatabaseType) -> bool:
    return DATABASE_QUERY_LANGUAGE.get(db_type) == QueryLanguage.SQL


# ── Derived routing sets (the SDK executor reads these) ──────────────
# String dialect tokens (``DatabaseType`` values), so consumers can route
# on the raw ``database_type`` string a connection is registered with.
SQL_DIALECTS = frozenset(t.value for t in DatabaseType if _is_sql(t))
NATIVE_DIALECTS = frozenset(t.value for t in NATIVE_EXEC_TOOL_BY_TYPE)

SQL_EXEC_TOOLS = frozenset({SQL_EXEC_TOOL}) | _PER_DIALECT_SQL_TOOLS
NATIVE_EXEC_TOOLS = frozenset(NATIVE_EXEC_TOOL_BY_TYPE.values())

# String → native exec tool, for the engine's emit side (it holds a raw
# dialect string, not a DatabaseType).
NATIVE_EXEC_TOOL_BY_DIALECT = {
    t.value: tool for t, tool in NATIVE_EXEC_TOOL_BY_TYPE.items()
}

CATALOG_TOOLS = frozenset({LIST_TABLES_TOOL, DESCRIBE_TABLE_TOOL})


def exec_vocabulary(dialect: str) -> Tuple[str, str]:
    """Return ``(exec tool name, payload input key)`` for a dialect string.

    SQL-family dialects run through :data:`SQL_EXEC_TOOL` with the
    statement under :data:`SQL_PAYLOAD_KEY`; each non-SQL dialect has its
    own exec tool with the native payload under :data:`NATIVE_PAYLOAD_KEY`.

    Raises :class:`ValueError` for a dialect with no exec vocabulary —
    either an unknown token, or a known :class:`DatabaseType` that has no
    query-execution surface (e.g. one still lacking a native exec tool).
    Never silently falls through to a tool the SDK would refuse.
    """
    key = (dialect or "").lower()
    try:
        db_type = DatabaseType(key)
    except ValueError as e:
        raise ValueError(
            f"unknown dialect {dialect!r} — not a known database type, so "
            f"the exec tool vocabulary cannot be resolved"
        ) from e
    if _is_sql(db_type):
        return SQL_EXEC_TOOL, SQL_PAYLOAD_KEY
    tool = NATIVE_EXEC_TOOL_BY_TYPE.get(db_type)
    if tool is not None:
        return tool, NATIVE_PAYLOAD_KEY
    raise ValueError(
        f"no exec tool vocabulary for dialect {dialect!r} — this database "
        f"type has no query-execution tool wired yet"
    )


# Per-dialect note the query GENERATOR (engine) shows the model when it writes a
# query for this dialect. This lives here — the dialect-vocabulary owner — so the
# engine's author prompt stays dialect-agnostic and never hardcodes one dialect's
# rules (cross-repo vocabulary defined once; the advice, not rules / dialect-agnostic
# prompt rules). SQL-family governed execution shadows each scoped object in a
# CTE and resolves a schema-/database-qualified reference to the BASE table,
# bypassing the shadow — so a governed SQL query must name objects by their bare,
# unqualified name.
_SQL_AUTHORING_GUIDANCE = (
    "Reference each object by its bare, unqualified name — the object name "
    "alone, with no schema or database qualifier. Governed execution binds the "
    "access policy to the bare name and rejects a qualified reference."
)


def authoring_guidance(dialect: str, connector: Any = None) -> Optional[str]:
    """A per-dialect note for the model WRITING a query in ``dialect``, or None.

    The engine's author prompt is dialect-agnostic; a dialect's own query-writing
    constraints belong to the dialect's owning layer, injected per-connection
    by the engine — never hardcoded in the shared prompt.

    * SQL-family dialects get the shared bare-name note above, preceded by
      the connector's own note when it declares one (Db2, Teradata, Druid,
      the files / lakes connectors, … each add their dialect's syntax rules).
    * Every other dialect's note is owned by its connector package alone.

    The connector's note is its ``authoring_guidance`` attribute. ``connector``
    (a connector class or instance) is asked when given; otherwise the
    dialect's registered connector is looked up in
    :class:`~datalic_db_core.registry.ConnectorRegistry`. A process with no
    driver installed for the dialect (the engine deliberately has none) gets
    only the shared note (SQL) or None (non-SQL) here, and relies on the SDK
    shipping the connector's note with the discovered schema.

    Unknown dialects return None; this never raises.
    """
    try:
        db_type = DatabaseType((dialect or "").lower())
    except ValueError:
        return None
    if connector is None:
        from datalic_db_core.registry import ConnectorRegistry

        connector = ConnectorRegistry.get(db_type.value)
    note = getattr(connector, "authoring_guidance", None) if connector is not None else None
    own = note if isinstance(note, str) and note.strip() else None
    if _is_sql(db_type):
        return f"{own.strip()}\n{_SQL_AUTHORING_GUIDANCE}" if own else _SQL_AUTHORING_GUIDANCE
    return own


#: An exec instruction input key the engine (never the model) sets when it will
#: compute the answer itself from the rows — a final step over a listing, or a
#: cross-source match. ``True`` asks the SDK to ship every row the query
#: returned (still bounded by the operator's ``max_rows`` ceiling) instead of
#: the usual preview: a figure computed from a preview would silently count
#: only its first rows.
ALL_ROWS_KEY = "all_rows"


def query_aggregates(dialect: str, connector: Any = None) -> bool:
    """Whether ``dialect``'s query language can group, count and total rows itself.

    Most query languages can (SQL ``GROUP BY``, a Mongo ``$group``, a search
    engine's aggregations). Some can only list the matching items — the engine
    then fetches the listing and computes the figure itself, and must know to
    do so rather than show the listing as the answer.

    The connector that owns the dialect says so with a ``query_aggregates``
    attribute set to ``False``; ``connector`` (a class or an instance) is asked
    when given, otherwise the dialect's registered connector. Like
    :func:`authoring_guidance`, the engine installs no driver, so the SDK ships a
    ``False`` answer inside the discovered profile.

    True when nothing says otherwise (an unknown dialect, a connector that
    declares nothing): the engine's own check — a listing shown for a question
    that asks for a figure is never verified — covers a store that cannot.
    Never raises.
    """
    if connector is None:
        try:
            db_type = DatabaseType((dialect or "").lower())
        except ValueError:
            return True
        from datalic_db_core.registry import ConnectorRegistry

        connector = ConnectorRegistry.get(db_type.value)
    flag = getattr(connector, "query_aggregates", True) if connector is not None else True
    return flag is not False


__all__ = [
    "ALL_ROWS_KEY",
    "query_aggregates",
    "LIST_TABLES_TOOL",
    "DESCRIBE_TABLE_TOOL",
    "CATALOG_TOOLS",
    "authoring_guidance",
    "SQL_EXEC_TOOL",
    "SQL_PAYLOAD_KEY",
    "NATIVE_PAYLOAD_KEY",
    "NATIVE_EXEC_TOOL_BY_TYPE",
    "NATIVE_EXEC_TOOL_BY_DIALECT",
    "SQL_DIALECTS",
    "NATIVE_DIALECTS",
    "SQL_EXEC_TOOLS",
    "NATIVE_EXEC_TOOLS",
    "exec_vocabulary",
]
