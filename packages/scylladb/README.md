# datalic-scylladb

ScyllaDB connector, a thin package over the shared datalic-cassandra driver.

Its code and settings are in [`datalic-cassandra`](../cassandra); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_scylladb import ScyllaDBConnector

db = ScyllaDBConnector({...})  # settings: see datalic-cassandra
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `scylladb`.

## Differences from Apache Cassandra (handled in the family driver)

| Surface | On ScyllaDB |
|---|---|
| Native protocol | Pinned to **v4** (ScyllaDB does not speak v5; a v5 pin fails the handshake). Override with `protocol_version`. |
| Version | Read from `system.versions` and shown as `ScyllaDB 6.2.x`. `system.local.release_version` is a fixed Cassandra-compat value and is not used. |
| Internal keyspaces | `system_replicated_keys`, `system_auth_v2`, `system_distributed_everywhere` are hidden along with Cassandra's `system*` keyspaces. |
| Indexes | Listed as `global secondary` (backed by a materialized view) or `local secondary` (scoped to one partition); custom indexes keep their class name. |

Everything else — keyspace/table listing, column roles (partition key /
clustering order), partition reads, distinct partition keys, token-order
paging, DDL — behaves like the family driver.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `hosts` (or `host`) | str / list | `127.0.0.1` | Contact points, comma-separated or a list |
| `port` | int | `9042` | CQL port |
| `keyspace` (or `database`) | str | none | Default keyspace; without it, tables are listed as `keyspace.table` across every user keyspace |
| `username` (or `user`) | str | none | Login role (password authentication) |
| `password` | str | `""` | Login password |
| `protocol_version` | int | `4` | Native protocol version (3, 4 or 5) |
| `timeout` | float | `10` connect / `30` per request | Seconds |

## Read-only setup

The connector refuses anything but a single `SELECT` before it reaches the
server. As defence in depth, connect with a role that can only read:

```sql
-- requires authenticator: PasswordAuthenticator and authorizer: CassandraAuthorizer
CREATE ROLE datalic_reader WITH PASSWORD = '<password>' AND LOGIN = true;
GRANT SELECT ON KEYSPACE <keyspace> TO datalic_reader;
-- table listings and column roles read the schema tables
GRANT SELECT ON KEYSPACE system_schema TO datalic_reader;
```

## Example (real, runnable)

`examples/` contains a Docker Compose file (one shard, 400 MB, developer
mode, 1.5 GB container limit), a seeder, and a usage script that imports from
**this** package:

```bash
docker compose -p p7wrap-scylladb -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-scylladb -f examples/docker-compose.yml down -v
```

Live tests for the key sit in the family package:

```bash
DATALIC_INTEGRATION=1 SCYLLA_TEST_PORT=19042 python -m pytest ../cassandra/tests/test_scylladb.py -q
```

## Licence

Apache-2.0
