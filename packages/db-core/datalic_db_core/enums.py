"""Database type and query language enums."""

from enum import Enum


class DatabaseType(str, Enum):
    """All supported database types across datalic-* libraries."""

    # SQL
    POSTGRESQL = "postgresql"
    MYSQL = "mysql"
    MARIADB = "mariadb"
    SQLITE = "sqlite"
    DUCKDB = "duckdb"
    SQLSERVER = "sqlserver"
    ORACLE = "oracle"
    SNOWFLAKE = "snowflake"
    BIGQUERY = "bigquery"
    REDSHIFT = "redshift"
    CLICKHOUSE = "clickhouse"
    DATABRICKS = "databricks"
    COCKROACHDB = "cockroachdb"
    TRINO = "trino"
    PRESTO = "presto"
    ATHENA = "athena"
    SINGLESTORE = "singlestore"
    TIMESCALEDB = "timescaledb"
    SYNAPSE = "synapse"
    # MySQL-wire family (served by the datalic-mysql driver)
    TIDB = "tidb"
    PLANETSCALE = "planetscale"
    STARROCKS = "starrocks"
    DORIS = "doris"
    AURORA_MYSQL = "aurora-mysql"
    # PostgreSQL-wire family (served by the datalic-postgresql driver)
    YUGABYTEDB = "yugabytedb"
    GREENPLUM = "greenplum"
    ALLOYDB = "alloydb"
    AURORA_POSTGRES = "aurora-postgres"
    # TDS / T-SQL family (served by the datalic-sqlserver driver)
    FABRIC = "fabric"
    # DuckDB family (served by the datalic-duckdb driver)
    MOTHERDUCK = "motherduck"
    # Enterprise SQL
    SAPHANA = "saphana"
    DB2 = "db2"
    TERADATA = "teradata"
    VERTICA = "vertica"
    EXASOL = "exasol"
    FIREBIRD = "firebird"
    INFORMIX = "informix"
    # SQL engines / lakehouse query engines
    DRUID = "druid"
    PINOT = "pinot"
    DREMIO = "dremio"
    HIVE = "hive"
    SPARK = "spark"
    IMPALA = "impala"
    FIREBOLT = "firebolt"
    # Managed SQL services with their own driver
    SPANNER = "spanner"
    TIMESTREAM = "timestream"
    # Log / telemetry analytics (Kusto Query Language)
    KUSTO = "kusto"
    # Event streams (ksqlDB over Apache Kafka)
    KSQLDB = "ksqldb"

    # Files and lakes (a scoped DuckDB engine reads them; SQL)
    FILES = "files"
    OBJECTSTORE = "objectstore"
    S3 = "s3"
    GCS = "gcs"
    AZUREBLOB = "azureblob"
    ICEBERG = "iceberg"
    DELTA = "delta"
    GOOGLESHEETS = "googlesheets"

    # Document
    MONGODB = "mongodb"
    DYNAMODB = "dynamodb"
    FIRESTORE = "firestore"
    COUCHBASE = "couchbase"
    COSMOSDB = "cosmosdb"
    DOCUMENTDB = "documentdb"
    COUCHDB = "couchdb"
    RAVENDB = "ravendb"

    # Wide-column
    CASSANDRA = "cassandra"
    SCYLLADB = "scylladb"
    BIGTABLE = "bigtable"
    HBASE = "hbase"

    # Search
    ELASTICSEARCH = "elasticsearch"
    OPENSEARCH = "opensearch"
    SOLR = "solr"
    MEILISEARCH = "meilisearch"
    TYPESENSE = "typesense"
    ALGOLIA = "algolia"
    VESPA = "vespa"

    # Graph
    NEO4J = "neo4j"
    NEPTUNE = "neptune"
    MEMGRAPH = "memgraph"
    ARANGODB = "arangodb"

    # Time Series
    INFLUXDB = "influxdb"
    QUESTDB = "questdb"
    TDENGINE = "tdengine"
    PROMETHEUS = "prometheus"
    VICTORIAMETRICS = "victoriametrics"
    KDB = "kdb"

    # Key-Value
    REDIS = "redis"
    VALKEY = "valkey"
    DRAGONFLY = "dragonfly"
    KEYDB = "keydb"
    AEROSPIKE = "aerospike"
    AZURETABLE = "azuretable"

    # Platform (PG-based, connect via PG wire protocol)
    SUPABASE = "supabase"
    NEON = "neon"

    # Vector (pgvector is a capability of POSTGRESQL, not a type here)
    PINECONE = "pinecone"
    WEAVIATE = "weaviate"
    QDRANT = "qdrant"
    MILVUS = "milvus"
    CHROMA = "chroma"
    LANCEDB = "lancedb"
    TURBOPUFFER = "turbopuffer"


class QueryLanguage(str, Enum):
    """Query language categories."""

    SQL = "sql"
    AGGREGATION_PIPELINE = "aggregation_pipeline"  # MongoDB
    QUERY_DSL = "query_dsl"  # Elasticsearch / OpenSearch
    CYPHER = "cypher"  # Neo4j
    FLUX = "flux"  # InfluxDB
    CQL = "cql"  # Cassandra / ScyllaDB
    PARTIQL = "partiql"  # DynamoDB
    REDIS_COMMAND = "redis_command"  # Redis
    FIRESTORE_QUERY = "firestore_query"  # Firestore
    VECTOR_QUERY = "vector_query"  # Vector stores (JSON vector-search shape)
    AQL = "aql"  # ArangoDB
    OPENCYPHER = "opencypher"  # Neptune (openCypher over HTTPS)
    GREMLIN = "gremlin"  # Gremlin traversals (Neptune's other language)
    SQLPP = "sqlpp"  # Couchbase SQL++ (N1QL)
    COSMOS_SQL = "cosmos_sql"  # Cosmos DB for NoSQL — SQL-like, not ANSI SQL
    MANGO = "mango"  # CouchDB Mango find / view reads
    RQL = "rql"  # RavenDB Query Language
    SOLR = "solr"  # Solr JSON Request API
    SEARCH_REQUEST = "search_request"  # JSON search request (Meilisearch / Typesense / Algolia)
    YQL = "yql"  # Vespa YQL
    KV_READ = "kv_read"  # JSON key / range read request (Bigtable, HBase, Aerospike, Azure Table)
    PROMQL = "promql"  # Prometheus
    METRICSQL = "metricsql"  # VictoriaMetrics (a PromQL superset)
    Q = "q"  # kdb+
    KQL = "kql"  # Kusto Query Language (Azure Data Explorer)
    KSQL = "ksql"  # ksqlDB's SQL over Kafka streams and tables


# Database type → default query language
DATABASE_QUERY_LANGUAGE: dict[DatabaseType, QueryLanguage] = {
    DatabaseType.POSTGRESQL: QueryLanguage.SQL,
    DatabaseType.MYSQL: QueryLanguage.SQL,
    DatabaseType.MARIADB: QueryLanguage.SQL,
    DatabaseType.SQLITE: QueryLanguage.SQL,
    DatabaseType.DUCKDB: QueryLanguage.SQL,
    DatabaseType.SQLSERVER: QueryLanguage.SQL,
    DatabaseType.ORACLE: QueryLanguage.SQL,
    DatabaseType.SNOWFLAKE: QueryLanguage.SQL,
    DatabaseType.BIGQUERY: QueryLanguage.SQL,
    DatabaseType.REDSHIFT: QueryLanguage.SQL,
    DatabaseType.CLICKHOUSE: QueryLanguage.SQL,
    DatabaseType.DATABRICKS: QueryLanguage.SQL,
    DatabaseType.COCKROACHDB: QueryLanguage.SQL,
    DatabaseType.TRINO: QueryLanguage.SQL,
    DatabaseType.PRESTO: QueryLanguage.SQL,
    DatabaseType.ATHENA: QueryLanguage.SQL,
    DatabaseType.SINGLESTORE: QueryLanguage.SQL,
    DatabaseType.TIMESCALEDB: QueryLanguage.SQL,
    DatabaseType.SYNAPSE: QueryLanguage.SQL,
    DatabaseType.SUPABASE: QueryLanguage.SQL,
    DatabaseType.NEON: QueryLanguage.SQL,
    DatabaseType.MONGODB: QueryLanguage.AGGREGATION_PIPELINE,
    DatabaseType.DOCUMENTDB: QueryLanguage.AGGREGATION_PIPELINE,
    DatabaseType.DYNAMODB: QueryLanguage.PARTIQL,
    DatabaseType.FIRESTORE: QueryLanguage.FIRESTORE_QUERY,
    DatabaseType.ELASTICSEARCH: QueryLanguage.QUERY_DSL,
    DatabaseType.OPENSEARCH: QueryLanguage.QUERY_DSL,
    DatabaseType.NEO4J: QueryLanguage.CYPHER,
    DatabaseType.INFLUXDB: QueryLanguage.FLUX,
    DatabaseType.REDIS: QueryLanguage.REDIS_COMMAND,
    DatabaseType.VALKEY: QueryLanguage.REDIS_COMMAND,
    DatabaseType.PINECONE: QueryLanguage.VECTOR_QUERY,
    DatabaseType.WEAVIATE: QueryLanguage.VECTOR_QUERY,
    DatabaseType.QDRANT: QueryLanguage.VECTOR_QUERY,
    DatabaseType.MILVUS: QueryLanguage.VECTOR_QUERY,
    DatabaseType.CHROMA: QueryLanguage.VECTOR_QUERY,
    # Wire-compatible / wrapper keys speak their family's language.
    DatabaseType.TIDB: QueryLanguage.SQL,
    DatabaseType.PLANETSCALE: QueryLanguage.SQL,
    DatabaseType.STARROCKS: QueryLanguage.SQL,
    DatabaseType.DORIS: QueryLanguage.SQL,
    DatabaseType.AURORA_MYSQL: QueryLanguage.SQL,
    DatabaseType.YUGABYTEDB: QueryLanguage.SQL,
    DatabaseType.GREENPLUM: QueryLanguage.SQL,
    DatabaseType.ALLOYDB: QueryLanguage.SQL,
    DatabaseType.AURORA_POSTGRES: QueryLanguage.SQL,
    DatabaseType.FABRIC: QueryLanguage.SQL,
    DatabaseType.MOTHERDUCK: QueryLanguage.SQL,
    DatabaseType.SAPHANA: QueryLanguage.SQL,
    DatabaseType.DB2: QueryLanguage.SQL,
    DatabaseType.TERADATA: QueryLanguage.SQL,
    DatabaseType.VERTICA: QueryLanguage.SQL,
    DatabaseType.EXASOL: QueryLanguage.SQL,
    DatabaseType.FIREBIRD: QueryLanguage.SQL,
    DatabaseType.INFORMIX: QueryLanguage.SQL,
    DatabaseType.DRUID: QueryLanguage.SQL,
    DatabaseType.PINOT: QueryLanguage.SQL,
    DatabaseType.DREMIO: QueryLanguage.SQL,
    DatabaseType.HIVE: QueryLanguage.SQL,
    DatabaseType.SPARK: QueryLanguage.SQL,
    DatabaseType.IMPALA: QueryLanguage.SQL,
    DatabaseType.SPANNER: QueryLanguage.SQL,
    DatabaseType.TIMESTREAM: QueryLanguage.SQL,
    DatabaseType.FIREBOLT: QueryLanguage.SQL,
    # QuestDB / TDengine speak SQL with time-series extensions; each
    # connector runs its own token-level guard in place of the AST guard.
    DatabaseType.QUESTDB: QueryLanguage.SQL,
    DatabaseType.TDENGINE: QueryLanguage.SQL,
    # Files and lakes: SQL over a scoped DuckDB engine.
    DatabaseType.FILES: QueryLanguage.SQL,
    DatabaseType.OBJECTSTORE: QueryLanguage.SQL,
    DatabaseType.S3: QueryLanguage.SQL,
    DatabaseType.GCS: QueryLanguage.SQL,
    DatabaseType.AZUREBLOB: QueryLanguage.SQL,
    DatabaseType.ICEBERG: QueryLanguage.SQL,
    DatabaseType.DELTA: QueryLanguage.SQL,
    DatabaseType.GOOGLESHEETS: QueryLanguage.SQL,
    # Non-SQL families.
    DatabaseType.COSMOSDB: QueryLanguage.COSMOS_SQL,
    DatabaseType.COUCHBASE: QueryLanguage.SQLPP,
    DatabaseType.COUCHDB: QueryLanguage.MANGO,
    DatabaseType.RAVENDB: QueryLanguage.RQL,
    DatabaseType.CASSANDRA: QueryLanguage.CQL,
    DatabaseType.SCYLLADB: QueryLanguage.CQL,
    DatabaseType.BIGTABLE: QueryLanguage.KV_READ,
    DatabaseType.HBASE: QueryLanguage.KV_READ,
    DatabaseType.AEROSPIKE: QueryLanguage.KV_READ,
    DatabaseType.AZURETABLE: QueryLanguage.KV_READ,
    DatabaseType.DRAGONFLY: QueryLanguage.REDIS_COMMAND,
    DatabaseType.KEYDB: QueryLanguage.REDIS_COMMAND,
    DatabaseType.SOLR: QueryLanguage.SOLR,
    DatabaseType.MEILISEARCH: QueryLanguage.SEARCH_REQUEST,
    DatabaseType.TYPESENSE: QueryLanguage.SEARCH_REQUEST,
    DatabaseType.ALGOLIA: QueryLanguage.SEARCH_REQUEST,
    DatabaseType.VESPA: QueryLanguage.YQL,
    DatabaseType.NEPTUNE: QueryLanguage.OPENCYPHER,
    DatabaseType.MEMGRAPH: QueryLanguage.CYPHER,
    DatabaseType.ARANGODB: QueryLanguage.AQL,
    DatabaseType.PROMETHEUS: QueryLanguage.PROMQL,
    DatabaseType.VICTORIAMETRICS: QueryLanguage.METRICSQL,
    DatabaseType.KDB: QueryLanguage.Q,
    # ksqlDB looks like SQL, but push queries (EMIT CHANGES), stream DDL and
    # its statement set are not parseable as ANSI SQL; KQL is a pipe language.
    DatabaseType.KUSTO: QueryLanguage.KQL,
    DatabaseType.KSQLDB: QueryLanguage.KSQL,
    DatabaseType.LANCEDB: QueryLanguage.VECTOR_QUERY,
    DatabaseType.TURBOPUFFER: QueryLanguage.VECTOR_QUERY,
}
