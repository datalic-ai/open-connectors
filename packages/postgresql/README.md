# Datalic connector for PostgreSQL

Reads PostgreSQL with `asyncpg`: queries, tables and columns, indexes, constraints, query plans, running and slow queries, column statistics, and pgvector search. The package also has classes for databases that speak the PostgreSQL protocol, such as TimescaleDB, CockroachDB, Supabase, Neon and YugabyteDB.

**`execute` only reads.** The statement is parsed and refused unless it is a single read. It also refuses functions with side effects, such as `pg_terminate_backend`. Also connect with a database user that has read-only rights: that is the protection that
does not depend on this code.

## Example

```python
import asyncio

from datalic_postgresql import PostgreSQLConnector


async def main():
    db = PostgreSQLConnector({
        "host": "127.0.0.1", "port": 25432, "database": "shop", "user": "demo", "password": "demo-only",
    })
    await db.connect()
    try:
        for table in await db.list_tables():
            print(table["fully_qualified"])
        result = await db.execute("SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer ORDER BY total DESC")
        print(result.rows)
        schema = await db.describe_table("orders")
        print([(c.name, c.data_type) for c in schema.columns])
    finally:
        await db.disconnect()


asyncio.run(main())
```

`docker compose up -d` and `python tests/live/seed.py` at the root of this repository start and fill the database that
the example uses.

## Settings

| Setting | Meaning |
|---|---|
| `host`, `port`, `database`, `user`, `password` | Where and how to connect |
| `schema` | Schema to list; `public` by default |
| `ssl`, `ssl_ca` | TLS settings |
| `min_pool_size`, `max_pool_size`, `command_timeout` | Connection pool |

## Changing data

These run only when you call or set them. They do not ask first:

- `preview_row_edit` shows the statement for one changed row; `apply_row_edit` runs it.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.
- `prep_copy`, `prep_execute`, `prep_diff` and `prep_commit` clean a copy of a table, then swap it in.
- `kill_query` stops a running query or session.

## Policy-Scoped Execution

Two seams enforce an `AccessPolicy` (from `datalic-db-core`) natively:

- `apply_access_policy(obj, policy, available_columns, action=READ,
  subject=None)` — returns a scoped `SELECT`: the column mask becomes
  the projection (never `SELECT *`), the policy's row filters are
  AND-ed into the `WHERE`. A row filter may be a template carrying the
  `:subject` placeholder (`tenant_id = :subject`); the per-request
  `subject` value is validated by `datalic-db-core` (strict character
  allow-list, fail closed) and bound as a quoted SQL literal —
  subject `42` turns the filter into `(tenant_id = '42')`. A templated
  filter with no subject, or a subject outside the allow-list, raises
  `AccessDenied` — the filter is never run unbound and the value is
  never escaped into acceptability. Only the whole token `:subject`
  binds; `:subject_kind` or `:subjectX` are left untouched.
- `execute_scoped(query, scopes, *, max_rows=1000)` — runs an arbitrary
  native read with every scoped object resolved through its scoped
  `SELECT` instead of the base table. `scopes` maps a listed object name
  (`orders`, `public.orders`, or `"public"."orders"`) to the scoped
  `SELECT` composed by `apply_access_policy`.

The mechanism is CTE shadowing: each scope becomes a leading CTE named
with the object's leaf name, so every unqualified reference in the query
resolves to the scoped source — a masked column never leaves the driver
and every row filter applies. A query that already starts with `WITH`
gets the scoped CTEs merged in front.

Shapes CTE shadowing cannot cover raise `ValueError` (fail closed, the
SQL is never rewritten):

- a qualified reference to a scoped object (`public.orders`,
  `"public"."orders"`) — it would resolve to the base table and bypass
  the shadow;
- a query starting with `WITH RECURSIVE`;
- two scopes that collapse to the same leaf name.

```python
scoped = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
    {"public.orders": scoped},
)
```

## Database-enforced tenancy (RLS delegation)

When the customer's database already enforces tenant isolation with
PostgreSQL Row-Level Security, Datalic delegates to it instead of
rewriting queries. The engine then enforces isolation below every query
shape — including shapes query-level scoping refuses (recursive CTEs,
qualified references). Datalic's own query-level scoping
(`apply_access_policy` / `execute_scoped`) remains available on top as
defense-in-depth.

### Customer-side setup

Define a policy that reads the tenant from a session GUC, and enable
RLS on each tenant-scoped table:

```sql
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON orders
    USING (tenant_id = current_setting('app.tenant_id'));
```

Two things decide whether the policy actually applies to Datalic's
connection user:

- **The connection user must not own the table and must not have
  `BYPASSRLS`.** Postgres skips RLS entirely for the table owner and
  for roles with the `BYPASSRLS` attribute — a policy exists but
  filters nothing. Connect Datalic with a dedicated, unprivileged role.
- **Use `FORCE ROW LEVEL SECURITY` if the owner must be constrained
  too:** `ALTER TABLE orders FORCE ROW LEVEL SECURITY;` makes the
  policy apply even to the table owner (`BYPASSRLS` roles still skip
  it).

### How Datalic invokes it

```python
result = await conn.execute_rls(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
    subject="42",              # per-request tenant value (verified token)
    tenant_guc="app.tenant_id",
)
```

`execute_rls(query, *, subject, tenant_guc, max_rows=1000)` runs one
transaction: `SELECT set_config($1, $2, true)` binds the tenant GUC
(SET LOCAL semantics — both name and value are bound parameters, never
spliced into SQL), the query runs against the RLS-filtered tables, and
the transaction ends, taking the GUC with it — a pooled connection can
never leak one tenant's setting into another tenant's query.

Refused before anything reaches the database (fail closed):

- a write query, or a Postgres write-bypass function the read-only
  guard blocks (`ValueError`);
- a `tenant_guc` that is not a dotted lowercase identifier like
  `app.tenant_id` (`ValueError`);
- a `subject` outside `datalic-db-core`'s strict value allow-list
  (`AccessDenied`).

## Licence

Apache-2.0
