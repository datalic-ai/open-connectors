# Datalic open connectors

Python connectors for ten databases that **only read**. They share one interface, and they check every query before it
is sent. Made for reports, notebooks and AI agents: anything that should see the data but never change it.

| Database | Package | Also covers |
|---|---|---|
| [PostgreSQL](packages/postgresql) | `datalic-postgresql` | TimescaleDB, CockroachDB, Supabase, Neon, YugabyteDB and others |
| [MySQL](packages/mysql) | `datalic-mysql` | TiDB, StarRocks, Doris and others |
| [MariaDB](packages/mariadb) | `datalic-mariadb` | |
| [SQLite](packages/sqlite) | `datalic-sqlite` | |
| [DuckDB](packages/duckdb) | `datalic-duckdb` | CSV and Parquet files |
| [ClickHouse](packages/clickhouse) | `datalic-clickhouse` | |
| [MongoDB](packages/mongodb) | `datalic-mongodb` | Amazon DocumentDB |
| [Redis](packages/redis) | `datalic-redis` | Valkey, Dragonfly, KeyDB |
| [Elasticsearch](packages/elasticsearch) | `datalic-elasticsearch` | |
| [Neo4j](packages/neo4j) | `datalic-neo4j` | Memgraph |

The ten databases in the first column are tested against real servers. The ones under "Also covers" have unit tests only.

## Install

The packages are not on PyPI yet. Install from a copy of this repository, with Python 3.11 or newer:

```bash
pip install ./packages/db-core ./packages/postgresql
```

MariaDB also needs `./packages/mysql`.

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
`count_query` and `analyze_column`. Each package's README has an example that runs, and its settings.

## What "only reads" means

- SQL is parsed, not searched for words. `WITH x AS (DELETE …) SELECT …`, two statements in one, and functions with side
  effects such as `pg_terminate_backend` are refused. So is anything that cannot be parsed.
- MongoDB, Redis, Elasticsearch and Neo4j queries are checked by rules of their own.
- There is no setting that turns this off.

It is a second lock, not the only one. **Connect with a database user that has read-only rights.** If you find a query
that gets through, please tell us: see [SECURITY.md](SECURITY.md).

Access policies are also included: allowed tables, hidden or masked columns, and row filters, through `execute_scoped`.

## Test

```bash
pip install $(printf -- '-e %s ' packages/*) pytest pytest-asyncio
for p in packages/*; do pytest "$p/tests"; done   # no database needed

docker compose up -d
python tests/live/seed.py
pytest tests/live                                  # real databases, including attempts to write
```

## Licence

[Apache 2.0](LICENSE). The licence covers the code, not the Datalic name or logo.

Made by [Datalic](https://datalic.ai), which uses these connectors to answer questions about your data in plain language.
