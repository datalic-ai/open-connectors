# Datalic connector for ClickHouse

Reads ClickHouse with `clickhouse-driver`: queries, tables and columns, query plans, running and slow queries, and column statistics.

**`execute` only reads.** The statement is parsed and refused unless it is a single read, and ClickHouse is told to run it as read-only. Also connect with a database user that has read-only rights: that is the protection that
does not depend on this code.

## Example

```python
import asyncio

from datalic_clickhouse import ClickHouseConnector


async def main():
    db = ClickHouseConnector({
        "host": "127.0.0.1", "port": 29000, "database": "shop", "user": "demo", "password": "demo-only",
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
| `host`, `port`, `database`, `user`, `password` | Where and how to connect (native protocol, port 9000) |

## Changing data

These run only when you call or set them. They do not ask first:

- `preview_row_edit` shows the statement for one changed row; `apply_row_edit` runs it.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.
- `prep_copy`, `prep_execute`, `prep_diff` and `prep_commit` clean a copy of a table, then swap it in.

## Policy-Scoped Execution

Two seams enforce an `AccessPolicy` (from `datalic-db-core`) natively:

- `apply_access_policy(obj, policy, available_columns, action=READ,
  subject=None)` — returns a scoped `SELECT`: the column mask becomes
  the projection (never `SELECT *`), the policy's row filters are
  AND-ed into the `WHERE`. Identifiers come out backtick-quoted, the
  same form `list_tables` uses for `fully_qualified`. A row filter may
  be a template carrying the `:subject` placeholder
  (`tenant_id = :subject`); the per-request `subject` value is
  validated by `datalic-db-core` (strict character allow-list, fail
  closed) and bound as a quoted SQL literal — subject `42` turns the
  filter into `(tenant_id = '42')`. A templated filter with no
  subject, or a subject outside the allow-list, raises `AccessDenied`
  — the filter is never run unbound and the value is never escaped
  into acceptability. Only the whole token `:subject` binds;
  `:subject_kind` or `:subjectX` are left untouched.
- `execute_scoped(query, scopes, *, max_rows=1000)` — runs an arbitrary
  native read with every scoped object resolved through its scoped
  `SELECT` instead of the base table. `scopes` maps a listed object name
  (`orders`, `analytics.orders`, or `` `analytics`.`orders` ``) to the
  scoped `SELECT` composed by `apply_access_policy`.

The mechanism is CTE shadowing: each scope becomes a leading CTE in the
standard subquery form (`WITH name AS (SELECT ...)`) named with the
object's leaf name, so every unqualified reference in the query resolves
to the scoped source — a masked column never leaves the driver and every
row filter applies.

Shapes CTE shadowing cannot cover raise `ValueError` (fail closed, the
SQL is never rewritten):

- a qualified reference to a scoped object (`analytics.orders`,
  `` `analytics`.`orders` ``, `"analytics"."orders"`) — it would resolve
  to the base table and bypass the shadow;
- ANY query that already starts with `WITH`, recursive or not.
  `WITH RECURSIVE` can never take a merged CTE list; a plain leading
  `WITH` is refused too because ClickHouse's `WITH` may be the
  scalar-expression form (`WITH expr AS alias`), and the two forms
  cannot be reliably told apart without parsing the SQL — refusing
  both is the fail-closed v1 stance (rewrite the query without a
  leading `WITH`, e.g. inline the clause as a subquery);
- two scopes that collapse to the same leaf name.

```python
scoped = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
    {"analytics.orders": scoped},
)
```

### Engine-side alternative: native row policies

When the customer's ClickHouse already enforces tenant isolation with
native row policies (`CREATE ROW POLICY ... ON db.table FOR SELECT USING
tenant_id = ... TO role`, keyed by the connecting role/user), Datalic can
delegate to the engine instead of rewriting queries. The engine then
enforces isolation below every query shape — including shapes
query-level scoping refuses (leading `WITH`, qualified references).
Datalic's own query-level scoping (`apply_access_policy` /
`execute_scoped`) remains available on top as defense-in-depth. Note
that native row policies filter rows only; column masking still needs
the projection from `apply_access_policy` (or engine-side column-level
`GRANT`s).

## Licence

Apache-2.0
