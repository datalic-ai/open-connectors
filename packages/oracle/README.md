# datalic-oracle

Full-featured Oracle Database connector with data dictionary views.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_oracle import OracleConnector

db = OracleConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `oracle`.

## Settings

The settings the code reads: `host`, `max_pool_size`, `min_pool_size`, `password`, `port`, `service_name`, `sid`, `user`, `username`.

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
  AND-ed into the `WHERE`. Identifiers are ANSI double-quoted
  case-exact — the `ObjectRef` and column names carry the
  case-as-stored form the data dictionary returns (upper case for
  identifiers created unquoted), matching `list_tables`'
  `"SCHEMA"."TABLE"` output. A row filter may be a template carrying
  the `:subject` placeholder (`TENANT_ID = :subject`); the per-request
  `subject` value is validated by `datalic-db-core` (strict character
  allow-list, fail closed) and bound as a quoted SQL literal —
  subject `42` turns the filter into `(TENANT_ID = '42')`. The binding
  happens before the SQL reaches oracledb: Oracle's native bind syntax
  is `:name`, so a residual `:subject` token would otherwise be an
  unbound bind variable (ORA-01008). A templated filter with no
  subject, or a subject outside the allow-list, raises `AccessDenied`
  — the filter is never run unbound and the value is never escaped
  into acceptability. Only the whole token `:subject` binds;
  `:subject_kind` or `:subjectX` are left untouched.
- `execute_scoped(query, scopes, *, max_rows=1000)` — runs an arbitrary
  native read with every scoped object resolved through its scoped
  `SELECT` instead of the base table. `scopes` maps a listed object name
  (`ORDERS`, `SCOTT.ORDERS`, or `"SCOTT"."ORDERS"`) to the scoped
  `SELECT` composed by `apply_access_policy`.

The mechanism is CTE shadowing (subquery factoring, `WITH ... AS
(...)`, supported since 11gR2): each scope becomes a leading CTE named
with the object's leaf name, so every unqualified reference in the
query resolves to the scoped source — a masked column never leaves the
driver and every row filter applies. A query that already starts with
`WITH` gets the scoped CTEs merged in front.

Shapes CTE shadowing cannot cover raise `ValueError` (fail closed, the
SQL is never rewritten):

- a qualified reference to a scoped object (`SCOTT.ORDERS`,
  `"SCOTT"."ORDERS"`, any casing, plain or quoted) — it would resolve
  to the base table and bypass the shadow;
- a recursive query. Oracle spells recursion as a *plain* `WITH` whose
  CTE body references its own name (no `RECURSIVE` keyword), so an
  original query that opens its own `WITH` has each CTE body scanned
  for a self-reference; a `WITH RECURSIVE` spelling or a
  recursive-only `SEARCH` / `CYCLE` clause refuses on sight; a leading
  `WITH` whose CTE list cannot be parsed confidently refuses too
  (conservative — an unproven shape is treated as unsafe);
- two scopes that collapse to the same leaf name.

```python
scoped = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    "SELECT CUSTOMER_ID, SUM(TOTAL) FROM ORDERS GROUP BY CUSTOMER_ID",
    {"SCOTT.ORDERS": scoped},
)
```

Native alternative (future work, not implemented): Oracle Virtual
Private Database (VPD) can enforce tenant isolation inside the server —
a `DBMS_RLS` policy function reads the tenant from an application
context set per session via `DBMS_SESSION.SET_CONTEXT`. Delegating to
VPD (the way the PostgreSQL connector delegates to RLS) would enforce
isolation below every query shape, including the shapes query-level
scoping refuses. This connector does not implement that delegation
yet; the two query-level seams above are the enforcement surface.

## Licence

Apache-2.0
