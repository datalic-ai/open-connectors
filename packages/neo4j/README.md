# Datalic connector for Neo4j

Reads Neo4j: Cypher queries, node labels and their properties, indexes, running queries, column statistics and vector search. It also has a class for Memgraph.

**`execute` only reads.** Cypher that writes, and procedures that are not known to be reads, are refused. The session is opened for reading. Also connect with a database user that has read-only rights: that is the protection that
does not depend on this code.

## Example

```python
import asyncio

from datalic_neo4j import Neo4jConnector


async def main():
    db = Neo4jConnector({"uri": "bolt://127.0.0.1:27687", "user": "neo4j", "password": "demo-only"})
    await db.connect()
    try:
        for label in await db.list_tables():
            print(label["name"])
        result = await db.execute("MATCH (c:Customer)-[:PLACED]->(o:Order) RETURN c.name AS customer, sum(o.amount) AS total")
        print(result.rows)
    finally:
        await db.disconnect()


asyncio.run(main())
```

`docker compose up -d` and `python tests/live/seed.py` at the root of this repository start and fill the database that
the example uses.

## Settings

| Setting | Meaning |
|---|---|
| `uri` | For example `bolt://host:7687` |
| `user`, `password`, `database` | How to connect |
| `encrypted` | Use TLS |

## Changing data

These run only when you call or set them. They do not ask first:

- `preview_row_edit` shows the statement for one changed row; `apply_row_edit` runs it.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.
- `prep_copy`, `prep_execute`, `prep_diff` and `prep_commit` clean a copy of a table, then swap it in.

## Access Policy (governed reads)

The connector implements the `SupportsAccessPolicy` port from
`datalic-db-core` with two seams:

### 1. `apply_access_policy(obj, policy, available_columns, action=READ, subject=None)`

Returns the policy-scoped read of one node label as a dict:

```python
{
    "cypher": "MATCH (n:`Customer`) WHERE n.`tenant_id` = $subject "
              "RETURN n.`name` AS `name`, n.`score` AS `score`",
    "params": {"subject": "acme-42"},
}
```

- **Column mask** — the `RETURN` projection names only the policy-visible
  properties; it is never `RETURN n` (the whole node would leak masked
  properties).
- **Row filters** — each policy row filter must be the canonical structured
  JSON form `{"property": "tenant_id", "equals": ":subject"}`. The driver
  composes the Cypher predicate itself and binds every comparison value as
  a query parameter; free-form Cypher text in a policy is refused with
  `AccessDenied` (it would be an injection surface). Multiple filters AND.
- **Subject** — a `":subject"`-templated filter binds the validated
  per-request tenant value as the `$subject` parameter. A templated filter
  with no (safe) subject raises `AccessDenied` (fail-closed).
- Labels and property names are backtick-quoted with backticks doubled, so
  a hostile catalog name cannot escape its literal position.

### 2. `execute_scoped(query, scopes, *, max_rows=1000)` — deliberately conservative

Folding scopes into **arbitrary** Cypher safely requires parsing the query:
an unlabeled `MATCH (n)`, a variable-length path, a `CALL {}` subquery, or a
procedure can all reach a scoped label, and a textual rewrite would miss
them and leak masked data. This driver does not attempt it. Instead:

- A payload that **is** a driver-composed scoped read (matches a scope's
  own `cypher`) executes with its bound parameters, capped by `max_rows`
  (`LIMIT`).
- Any other Cypher under a non-empty scope set is **refused** with a clear
  `ValueError`. This honest refusal is the intended v1 behavior for
  arbitrary queries — fail closed beats a leaky fold.
- Write clauses (`CREATE` / `MERGE` / `DELETE` / `SET` / `REMOVE` /
  mutating procedures / admin DDL) are refused up front by the Cypher
  read-only guard, regardless of scope matching.

### Native alternatives for tenant isolation

When arbitrary constrained Cypher is needed, isolate at the server instead
of the driver:

- **Database per tenant** (Neo4j 4.x+ multi-database) — the idiomatic
  Neo4j isolation model; each tenant connects to its own database and no
  query-side filtering is needed.
- **Enterprise RBAC** — label- and property-level `DENY`/`GRANT`
  privileges are enforced engine-side, masking data before it ever reaches
  the driver.

## Licence

Apache-2.0
