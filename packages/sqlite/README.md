# Datalic connector for SQLite

Reads a SQLite file with `aiosqlite`: queries, tables and columns, indexes, query plans, column statistics and text search.

**`execute` only reads by default.** The statement is parsed and refused unless it is a single read, and the file is opened read-only. Also connect with a database user that has read-only rights: that is the protection that
does not depend on this code.

## Example

```python
import asyncio

from datalic_sqlite import SQLiteConnector


async def main():
    db = SQLiteConnector({"path": "shop.db"})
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
| `path` | The database file |
| `read_only` | `True` by default |

## Changing data

These run only when you call or set them. They do not ask first:

- `execute` runs writes too when you set `read_only` to `False`. The default is `True`.
- `preview_row_edit` shows the statement for one changed row; `apply_row_edit` runs it.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.
- `prep_copy`, `prep_execute`, `prep_diff` and `prep_commit` clean a copy of a table, then swap it in.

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
  (`orders`, `main.orders`, or `"main"."orders"`) to the scoped
  `SELECT` composed by `apply_access_policy`.

The mechanism is CTE shadowing (SQLite has full CTE support): each
scope becomes a leading CTE named with the object's leaf name, so every
unqualified reference in the query resolves to the scoped source — a
masked column never leaves the driver and every row filter applies. A
query that already starts with `WITH` gets the scoped CTEs merged in
front. Identifiers are quoted with double quotes (embedded quotes
escaped by doubling). The composed statement runs through the normal
`execute` path, so the read-only guard and `max_rows` truncation apply.

Shapes CTE shadowing cannot cover raise `ValueError` (fail closed, the
SQL is never rewritten):

- a qualified reference to a scoped object (`main.orders`,
  `"main"."orders"`, or an attached-database form like `other.orders`
  — `ATTACH DATABASE` makes qualified references real in SQLite) — it
  would resolve to the base table and bypass the shadow;
- a query starting with `WITH RECURSIVE`;
- two scopes that collapse to the same leaf name.

```python
scoped = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
    {"main.orders": scoped},
)
```

### Hard isolation: file per tenant

SQLite has a natural hard-isolation alternative that no query rewriting
can match: give each tenant its own database file and open one
connection per tenant DB. A connection to `tenant_42.db` physically
cannot read another tenant's rows — no query shape, recursive or
qualified, can escape the file. Use file-per-tenant when tenants map
cleanly to files; use the query-level scoping above when tenants share
one file, or on top of file separation as defense-in-depth for column
masking.

## Licence

Apache-2.0
