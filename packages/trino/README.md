# datalic-trino

Distributed SQL query connector with explain, stats, and sampling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_trino import TrinoConnector

db = TrinoConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `trino`, `presto`.

## Settings

The settings the code reads: `auth`, `catalog`, `host`, `http_scheme`, `port`, `schema`, `user`.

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
  AND-ed into the `WHERE`. The `FROM` uses the three-part
  `"catalog"."schema"."table"` form through the connection's pinned
  catalog, matching how the driver lists and describes objects. A row
  filter may be a template carrying the `:subject` placeholder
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
  (`orders`, `sales.orders`, `hive.sales.orders`, or the quoted
  `"hive"."sales"."orders"`) to the scoped `SELECT` composed by
  `apply_access_policy`.

The mechanism is CTE shadowing: each scope becomes a leading CTE named
with the object's leaf name, so every unqualified reference in the query
resolves to the scoped source — a masked column never leaves the driver
and every row filter applies. A query that already starts with `WITH`
gets the scoped CTEs merged in front.

Shapes CTE shadowing cannot cover raise `ValueError` (fail closed, the
SQL is never rewritten):

- a qualified reference to a scoped object — two-part
  (`sales.orders`, `"sales"."orders"`) or Trino's three-part
  (`hive.sales.orders`, `"hive"."sales"."orders"`) form — it would
  resolve to the base table and bypass the shadow;
- a query starting with `WITH RECURSIVE`;
- two scopes that collapse to the same leaf name.

```python
scoped = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
    {"sales.orders": scoped},
)
```

### Native alternative: Trino access control

When the cluster already enforces isolation natively, Datalic delegates
to it and keeps query-level scoping on top as defense-in-depth. Trino's
system access control (file-based rules or an Open Policy Agent plugin)
supports row filters and column masks keyed by the session user —
connect Datalic with a per-tenant session user (or impersonation) and
the coordinator applies the policy below every query shape, including
shapes query-level scoping refuses (recursive CTEs, qualified
references).

## Read-only principal (required)

Datalic refuses anything but a single read before a query leaves the
connector (a parser-based read-only guard). That guard is one layer; this
engine has no per-query "read only" switch the connector can turn on, so the
second layer must be the credential itself. **Connect with a principal that
can only read.** If the guard ever misses a write, the database refuses it.

Trino delegates writes to each catalog's connector, so restrict the Datalic
`user` in Trino's access control. With file-based access control
(`etc/rules.json`):

```json
{
  "catalogs": [
    {"user": "datalic_reader", "catalog": "<catalog>", "allow": "read-only"}
  ],
  "tables": [
    {"user": "datalic_reader", "privileges": ["SELECT"]}
  ]
}
```

With Ranger / OPA / a custom system access control, grant the same: `SELECT`
only, no `INSERT` / `DELETE` / `UPDATE` / `CREATE` / `DROP` / procedure
execution. Also make the credentials Trino uses for each underlying catalog
read-only where the source supports it — a catalog configured with a writable
source account is writable from any Trino user the rules let through.

## Licence

Apache-2.0
