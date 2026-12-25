# datalic-memgraph

Memgraph connector, a thin package over the shared datalic-neo4j (Bolt / Cypher) driver.

Its code and settings are in [`datalic-neo4j`](../neo4j); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_memgraph import MemgraphConnector

db = MemgraphConnector({...})  # settings: see datalic-neo4j
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `memgraph`.

## Differences vs Neo4j, handled in the family driver

Memgraph's Cypher is close to Neo4j's, but its catalog and admin surface is
its own. The `memgraph` key routes each surface to what the server actually
has, instead of letting a Neo4j-only call fail at runtime:

| Surface | On Memgraph |
|---|---|
| Labels / relationship types / property keys | No `db.labels()` family — read from the graph with a bounded `MATCH … DISTINCT` (up to 1000 names). |
| Version | `SHOW VERSION` → `Memgraph <x.y.z>`. |
| Indexes / constraints | `SHOW INDEX INFO` / `SHOW CONSTRAINT INFO`. Memgraph indexes have no name, so an index is named by what it covers (`:Person(name)`); its DDL is rebuilt from the catalog row. |
| Procedures / functions | `CALL mg.procedures()` / `CALL mg.functions()`. |
| `EXPLAIN` / `PROFILE` | Memgraph returns the plan as result rows; the connector renders them as plan text. |
| Databases | One database (`memgraph`). Multi-tenancy is an Enterprise feature; the session names a database only when you configure one. |
| Database stats | Node and edge counts from `SHOW STORAGE INFO`. |
| Vector search | Memgraph 3.x vector indexes (`SHOW VECTOR INDEX INFO`, `vector_search.search`), governed like every other read. The score is a cosine similarity (bigger is nearer). |

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `uri` | str | `bolt://localhost:7687` | Bolt URI (`bolt+s://` for TLS) |
| `username` | str | `""` | Login user. Leave empty when authentication is off (the Memgraph default). |
| `password` | str | `""` | Login password |
| `database` | str | none | Enterprise multi-tenancy only: the tenant database to use. Leave unset on Community. |
| `encrypted` | bool | driver default | Force TLS on or off for a plain `bolt://` URI |

## Read-only setup

Datalic refuses writes before they reach the server: every Cypher mutation
clause (`CREATE`, `MERGE`, `SET`, `DELETE`, `REMOVE`, `LOAD CSV`), every `DROP`,
Memgraph's own server statements (`STORAGE MODE`, `FREE MEMORY`,
`LOCK DATA DIRECTORY`, `RECOVER SNAPSHOT`, `ANALYZE GRAPH`,
`TERMINATE TRANSACTIONS`, stream and replication statements, `LOAD PARQUET` /
`LOAD JSONL`) and query modules that write or reach outside the database
(`mg.load*`, `create.*`, `merge.*`, `refactor.*`, `periodic.*`, `do.*`,
`export_util.*`, `import_util.*`, `migrate.*`).

The check looks at the whole query (string literals and comments ignored),
not just its first word, and fails closed: an unterminated string literal or a
second statement is refused. Reads also open the driver session in READ
access mode — but note that Memgraph does **not** enforce it: verified live on
Memgraph 3.2.1, a `CREATE` sent in a READ-mode session was accepted. On
Community the client-side check is the only barrier.

For defence in depth, also give Datalic a user that cannot write:

- **Memgraph Community** has a single built-in user model with no privileges:
  any authenticated user can do anything. There is no server-side read-only
  user — the connector's guard is the protection.
- **Memgraph Enterprise** supports role-based access control. Create a user
  that can only read:

  ```cypher
  CREATE USER datalic_reader IDENTIFIED BY '<password>';
  GRANT MATCH TO datalic_reader;
  -- Optionally narrow to specific labels:
  -- GRANT READ ON NODES CONTAINING LABELS :<Label> TO datalic_reader;
  ```

  `MATCH` is the read privilege; leave `CREATE`, `MERGE`, `SET`, `DELETE`,
  `REMOVE`, `INDEX`, `CONSTRAINT`, `DUMP`, `STREAM`, `STORAGE_MODE` and the
  other admin privileges ungranted.

## Example (real, runnable)

`examples/` contains a Docker Compose file (memory-capped at 1 GB), a seeder,
and a usage script that imports from **this** package:

```bash
docker compose -p p7wrap-memgraph -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-memgraph -f examples/docker-compose.yml down -v
```

The family's live tests run against the same container:

```bash
MEMGRAPH_TEST_URI=bolt://127.0.0.1:17688 \
  python -m pytest ../neo4j/tests/test_memgraph_live.py -q
```

Actual output from a run against `memgraph/memgraph:3.2.1` (port 17688):

```
Seeded Memgraph with 7 nodes (Person, Movie, Doc)
registry 'memgraph' -> datalic_neo4j.memgraph.MemgraphConnector
version: Memgraph 3.2.1
labels: ['Doc', 'Movie', 'Person']
relationship types: ['ACTED_IN']
indexes on Person: [':Person(name)']
{'person': 'Alice', 'role': 'lead', 'movie': 'First Light'}
{'person': 'Bob', 'role': 'support', 'movie': 'First Light'}
plan:  * Produce {p.name} /  * Filter (p :Person) /  * ScanAll (p) /  * Once
write refused: CypherReadOnlyError
```

## Licence

Apache-2.0
