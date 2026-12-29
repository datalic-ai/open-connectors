# Datalic open connectors

Python connectors for 96 databases, warehouses, search engines and file stores. They share one
interface, and they check every query before it is sent, so a query that writes is refused. Changes are separate methods
that you call on purpose. Made for reports, notebooks and AI agents.

This is the connector code that the [Datalic](https://datalic.ai) app itself runs on.

**SQL databases:** [PostgreSQL](packages/postgresql) ✓ · [MySQL](packages/mysql) ✓ · [MariaDB](packages/mariadb) ✓ · [SQLite](packages/sqlite) ✓ · [Microsoft SQL Server](packages/sqlserver) · [Oracle](packages/oracle) · [IBM Db2](packages/db2) · [Informix](packages/informix) · [Firebird](packages/firebird) · [SAP HANA](packages/saphana) · [Supabase](packages/supabase) · [Neon](packages/neon) · [Google AlloyDB](packages/alloydb) · [Amazon Aurora PostgreSQL](packages/aurora-postgres) · [Amazon Aurora MySQL](packages/aurora-mysql) · [CockroachDB](packages/cockroachdb) · [YugabyteDB](packages/yugabytedb) · [TiDB](packages/tidb) · [SingleStore](packages/singlestore) · [PlanetScale](packages/planetscale) · [Google Spanner](packages/spanner)

**Warehouses and analytics:** [ClickHouse](packages/clickhouse) ✓ · [DuckDB](packages/duckdb) ✓ · [MotherDuck](packages/motherduck) · [Snowflake](packages/snowflake) · [Google BigQuery](packages/bigquery) · [Amazon Redshift](packages/redshift) · [Databricks](packages/databricks) · [Amazon Athena](packages/athena) · [Trino, Presto](packages/trino) · [Azure Synapse](packages/synapse) · [Microsoft Fabric](packages/fabric) · [Greenplum](packages/greenplum) · [Teradata](packages/teradata) · [Vertica](packages/vertica) · [Exasol](packages/exasol) · [Firebolt](packages/firebolt) · [Dremio](packages/dremio) · [StarRocks](packages/starrocks) · [Apache Doris](packages/doris) · [Apache Druid](packages/druid) · [Apache Pinot](packages/pinot) · [Apache Hive](packages/hive) · [Apache Spark SQL](packages/spark) · [Apache Impala](packages/impala) · [Azure Data Explorer (Kusto)](packages/kusto)

**Files and data lakes:** [Local files (CSV, Parquet, Excel, JSON)](packages/localfiles) · [S3, Google Cloud Storage, Azure Blob](packages/objectstore) · [Delta Lake](packages/delta) · [Apache Iceberg](packages/iceberg) · [Google Sheets](packages/googlesheets)

**Documents, keys and wide columns:** [MongoDB](packages/mongodb) ✓ · [Amazon DocumentDB](packages/documentdb) · [Couchbase](packages/couchbase) · [CouchDB](packages/couchdb) · [Google Firestore](packages/firestore) · [Azure Cosmos DB](packages/cosmosdb) · [Amazon DynamoDB](packages/dynamodb) · [ArangoDB](packages/arangodb) · [RavenDB](packages/ravendb) · [Redis](packages/redis) ✓ · [Valkey](packages/valkey) · [KeyDB](packages/keydb) · [Dragonfly](packages/dragonfly) · [Apache Cassandra](packages/cassandra) · [ScyllaDB](packages/scylladb) · [Apache HBase](packages/hbase) · [Google Bigtable](packages/bigtable) · [Azure Table Storage](packages/azuretable) · [Aerospike](packages/aerospike)

**Search and vectors:** [Elasticsearch](packages/elasticsearch) ✓ · [OpenSearch](packages/opensearch) · [Solr](packages/solr) · [Meilisearch](packages/meilisearch) · [Typesense](packages/typesense) · [Algolia](packages/algolia) · [Vespa](packages/vespa) · [Pinecone](packages/pinecone) · [Qdrant](packages/qdrant) · [Weaviate](packages/weaviate) · [Milvus](packages/milvus) · [Chroma](packages/chroma) · [LanceDB](packages/lancedb) · [Turbopuffer](packages/turbopuffer)

**Graphs:** [Neo4j](packages/neo4j) ✓ · [Memgraph](packages/memgraph) · [Amazon Neptune](packages/neptune)

**Time series and streams:** [TimescaleDB](packages/timescaledb) · [InfluxDB](packages/influxdb) · [QuestDB](packages/questdb) · [TDengine](packages/tdengine) · [Amazon Timestream](packages/timestream) · [Prometheus](packages/prometheus) · [VictoriaMetrics](packages/victoriametrics) · [kdb+](packages/kdb) · [ksqlDB](packages/ksqldb)

**How well each one is tested:** the ten marked ✓ run against real servers in this repository's tests, including attempts
to write through a query. The others have unit tests here; try them with your own database before you rely on them.

## Install

The packages are not on PyPI yet. Install from a copy of this repository, with Python 3.11 or newer:

```bash
pip install ./packages/db-core ./packages/postgresql
```

Some packages build on another one, and need it too. For example MariaDB needs `./packages/mysql`, and Supabase needs
`./packages/postgresql`. The first lines of each package's README say so.

Each package installs its database's own driver, under that driver's licence. The drivers for SAP HANA (`hdbcli`) and
Teradata (`teradatasql`) are not open source.

## Use

```python
import asyncio

from datalic_postgresql import PostgreSQLConnector


async def main():
    db = PostgreSQLConnector({"host": "localhost", "database": "shop", "user": "reader", "password": "..."})
    await db.connect()
    try:
        result = await db.execute("SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer")
        print(result.rows)
        await db.execute("DELETE FROM orders")  # raises ReadOnlyQueryError; nothing is sent
    finally:
        await db.disconnect()


asyncio.run(main())
```

Every connector has `connect`, `disconnect`, `test_connection`, `list_tables`, `describe_table`, `execute`,
`count_query` and `analyze_column`. Each package's README lists its settings.

## What is refused

`execute` is for reading:

- SQL is parsed, not searched for words. `WITH x AS (DELETE …) SELECT …`, two statements in one, and functions with side
  effects such as `pg_terminate_backend` are refused. So is anything that cannot be parsed.
- Databases that do not speak SQL are checked by rules of their own.
- **DuckDB files are opened for writing unless you set `read_only` to `True`.** SQLite, Redis, Chroma and Milvus only
  read by default, and have a setting that allows writes.

It is a second lock, not the only one. **Connect with a database user that has read-only rights** unless you mean to
write. If you find a query that gets through, please tell us: see [SECURITY.md](SECURITY.md).

## Changing data

Some connectors can also change data, through methods of their own. Nothing calls them for you, and they do not ask
first. Each package's README says which it has:

- **One row:** `preview_row_edit` shows the statement, `apply_row_edit` runs it.
- **A table:** `write_new`, `write_replace` and `write_in_place`. The last two keep a backup.
- **Cleaning:** `prep_copy`, `prep_execute`, `prep_diff` and `prep_commit` work on a copy, then swap it in.
- **Running queries:** `kill_query` stops one.

Many connectors also have access policies: allowed tables, hidden or masked columns, and row filters, through
`execute_scoped`.

## Test

```bash
pip install $(printf -- '-e %s ' packages/*) pytest pytest-asyncio gcsfs 'pyiceberg[sql-sqlite]'
for p in packages/*; do pytest "$p/tests"; done   # no database needed
pytest tests/test_every_connector.py               # a query that writes is refused, for every type

docker compose up -d
python tests/live/seed.py
pytest tests/live                                  # real databases, including queries that write
```

## Licence

[Apache 2.0](LICENSE). The licence covers the code, not the Datalic name or logo.

Made by [Datalic](https://datalic.ai), which uses these connectors to answer questions about your data in plain language. Datalic is a product of Zumy Labs.
