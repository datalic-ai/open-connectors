# datalic-redshift

Amazon Redshift connector (PostgreSQL wire-compatible).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_redshift import RedshiftConnector

db = RedshiftConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `redshift`.

## Settings

The settings the code reads: `database`, `host`, `password`, `port`, `schema`, `sslmode`, `user`, `username`.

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
gets the scoped CTEs merged in front. Redshift is Postgres-derived, so
identifiers are ANSI double-quoted (`"schema"."table"`).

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

## Database-enforced tenancy (RLS)

When the customer's cluster already enforces tenant isolation with
Amazon Redshift Row-Level Security, Datalic delegates to it instead of
rewriting queries. The database then enforces isolation below every
query shape — including shapes query-level scoping refuses (recursive
CTEs, qualified references). Datalic's own query-level scoping
(`apply_access_policy` / `execute_scoped`) remains available on top as
defense-in-depth.

### Customer-side setup

Define an RLS policy that reads the tenant from session context, attach
it, and turn RLS on for each tenant-scoped table:

```sql
CREATE RLS POLICY tenant_isolation
    WITH (tenant_id VARCHAR(64))
    USING (tenant_id = current_setting('app.tenant'));

ATTACH RLS POLICY tenant_isolation ON orders TO ROLE analytics_reader;
-- or: ATTACH RLS POLICY tenant_isolation ON orders TO PUBLIC;

ALTER TABLE orders ROW LEVEL SECURITY ON;
```

Connect Datalic with a dedicated, unprivileged user so the policy
actually applies: superusers, users with the `sys:secadmin` role, and
users granted `IGNORE RLS` bypass RLS entirely — a policy exists but
filters nothing for them.

### How Datalic invokes it

```python
result = await conn.execute_rls(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
    subject="42",          # per-request tenant value (verified token)
    tenant_guc="app.tenant",
)
```

`execute_rls(query, *, subject, tenant_guc, max_rows=1000)` runs one
transaction: `SELECT set_config($1, $2, true)` binds the tenant session
variable (SET LOCAL semantics — both name and value are bound
parameters, never spliced into SQL), the query runs against the
RLS-filtered tables, and the transaction ends, taking the setting with
it — a pooled connection can never leak one tenant's context into
another tenant's query. The RLS policy reads the value back with
`current_setting('app.tenant')`.

Refused before anything reaches the database (fail closed):

- a write query, including Redshift-specific write surfaces the
  cross-dialect keyword guard cannot see — COPY, UNLOAD, CALL
  (`ReadOnlyViolationError`);
- a `tenant_guc` that is not a dotted lowercase identifier like
  `app.tenant` (`ValueError`);
- a `subject` outside `datalic-db-core`'s strict value allow-list
  (`AccessDenied`).

## Licence

Apache-2.0
