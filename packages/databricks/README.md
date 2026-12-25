# datalic-databricks

Unity Catalog-aware Databricks SQL connector.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_databricks import DatabricksConnector

db = DatabricksConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `databricks`.

## Settings

The settings the code reads: `access_token`, `catalog`, `http_path`, `schema`, `server_hostname`.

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
  AND-ed into the `WHERE`. Identifiers are backtick-quoted (Spark SQL);
  the `FROM` is qualified the way `list_tables` qualifies objects —
  Unity Catalog three-part (`` `catalog`.`schema`.`table` ``), or
  two-part when the connection carries no catalog (Hive metastore).
  A row filter may be a template carrying the `:subject` placeholder
  (`tenant_id = :subject`); the per-request `subject` value is
  validated by `datalic-db-core` (strict character allow-list, fail
  closed) and bound as a quoted SQL literal — subject `42` turns the
  filter into `(tenant_id = '42')`. A templated filter with no subject,
  or a subject outside the allow-list, raises `AccessDenied` — the
  filter is never run unbound and the value is never escaped into
  acceptability. Only the whole token `:subject` binds;
  `:subject_kind` or `:subjectX` are left untouched.
- `execute_scoped(query, scopes, *, max_rows=1000)` — runs an arbitrary
  native read with every scoped object resolved through its scoped
  `SELECT` instead of the base table. `scopes` maps a listed object
  name (`orders`, `default.orders`, `main.default.orders`, or the
  backtick-quoted `` `main`.`default`.`orders` `` that `list_tables`
  emits) to the scoped `SELECT` composed by `apply_access_policy`.

The mechanism is CTE shadowing: each scope becomes a leading CTE named
with the object's leaf name, so every unqualified reference in the query
resolves to the scoped source — a masked column never leaves the driver
and every row filter applies. A query that already starts with `WITH`
gets the scoped CTEs merged in front.

Shapes CTE shadowing cannot cover raise `ValueError` (fail closed, the
SQL is never rewritten):

- a qualified reference to a scoped object — two-part
  (`default.orders`) or Unity Catalog three-part
  (`main.default.orders`), plain or backtick-quoted — it would resolve
  to the base table and bypass the shadow;
- a query starting with `WITH RECURSIVE` (Spark SQL does not support
  it; the token is refused defensively anyway);
- two scopes that collapse to the same leaf name.

```python
scoped = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
    {"main.default.orders": scoped},
)
```

## Read-only principal (required)

Datalic refuses anything but a single read before a query leaves the
connector (a parser-based read-only guard). That guard is one layer; this
engine has no per-query "read only" switch the connector can turn on, so the
second layer must be the credential itself. **Connect with a principal that
can only read.** If the guard ever misses a write, the database refuses it.

Use a service principal (or a dedicated user) whose `access_token` reads only.
With Unity Catalog:

```sql
GRANT USE CATALOG ON CATALOG <catalog> TO `datalic-reader`;
GRANT USE SCHEMA  ON SCHEMA  <catalog>.<schema> TO `datalic-reader`;
GRANT SELECT      ON SCHEMA  <catalog>.<schema> TO `datalic-reader`;
```

Give the principal `CAN USE` (not `CAN MANAGE`) on the SQL warehouse. Do not
grant `MODIFY`, `CREATE TABLE`, `CREATE SCHEMA`, `ALL PRIVILEGES` or
ownership of any object, and do not add the principal to workspace admins.
On a legacy Hive metastore, grant `USAGE` + `SELECT` on the database the same way.

## Licence

Apache-2.0
