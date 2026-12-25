# datalic-sqlserver

Full-featured SQL Server connector with DMV monitoring.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_sqlserver import SQLServerConnector

db = SQLServerConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `sqlserver`.

## Settings

The settings the code reads: `database`, `driver`, `host`, `max_pool_size`, `min_pool_size`, `password`, `port`, `schema`, `trust_server_certificate`, `user`, `username`.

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
  AND-ed into the `WHERE`. Identifiers are bracket-quoted
  (`[dbo].[orders]`, `[col]`), the SQL Server spelling that works
  regardless of the session's `QUOTED_IDENTIFIER` setting. A row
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
  (`orders`, `dbo.orders`, or `[dbo].[orders]`) to the scoped
  `SELECT` composed by `apply_access_policy`.

The mechanism is CTE shadowing: each scope becomes a leading CTE named
with the object's leaf name, so every unqualified reference in the query
resolves to the scoped source — a masked column never leaves the driver
and every row filter applies. A query that already starts with `WITH`
gets the scoped CTEs merged in front (T-SQL allows a single CTE list per
statement, and the statement-terminator rule is satisfied because the
scoped list opens the batch).

Shapes CTE shadowing cannot cover raise `ValueError` (fail closed, the
SQL is never rewritten):

- a qualified reference to a scoped object (`dbo.orders`,
  `[dbo].[orders]`, `db..orders`) — it would resolve to the base table
  and bypass the shadow;
- a query that begins with a semicolon (a `;WITH`-style batch prefix);
- a recursive CTE. T-SQL has no `RECURSIVE` keyword — a CTE is
  recursive when its body references its own name, so the driver scans
  each leading CTE body for its own name (plain or bracketed, whole
  token). A body that merely *mentions* its own name (in a string
  literal or a same-named column) is also refused — deliberate
  over-refusal on the fail-closed side. A leading `WITH` whose CTE
  list does not scan cleanly is refused for the same reason;
- two scopes that collapse to the same leaf name.

```python
scoped = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY customer_id",
    {"dbo.orders": scoped},
)
```

## Database-enforced tenancy (RLS)

When the customer's database already enforces tenant isolation with SQL
Server Row-Level Security, Datalic delegates to it instead of rewriting
queries. The engine then enforces isolation below every query shape —
including shapes query-level scoping refuses (recursive CTEs, qualified
references). Datalic's own query-level scoping (`apply_access_policy` /
`execute_scoped`) remains available on top as defense-in-depth.

### Customer-side setup

Define a predicate function that reads the tenant from
`SESSION_CONTEXT`, and bind it to each tenant-scoped table with a
security policy:

```sql
CREATE FUNCTION dbo.fn_tenant_predicate(@tenant_id NVARCHAR(128))
RETURNS TABLE
WITH SCHEMABINDING
AS RETURN
    SELECT 1 AS ok
    WHERE @tenant_id = CAST(SESSION_CONTEXT(N'tenant_id') AS NVARCHAR(128));

CREATE SECURITY POLICY dbo.tenant_isolation
    ADD FILTER PREDICATE dbo.fn_tenant_predicate(tenant_id) ON dbo.orders
    WITH (STATE = ON);
```

Two SQL Server-specific caveats:

- **Dynamic Data Masking is cosmetic — keep Datalic's real column
  mask.** DDM rewrites *displayed* values but the real data remains
  reachable (predicates, joins, casts, and brute-force comparisons leak
  it, and users with `UNMASK` see everything). Column protection must
  stay with `apply_access_policy`'s projection mask, which never names
  a denied column at all.
- **The connection user must not hold permissions that bypass the
  policy.** `ALTER ANY SECURITY POLICY`, ownership chains, or
  `db_owner` let a session disable or sidestep the predicate. Connect
  Datalic with a dedicated, unprivileged login.

### How Datalic invokes it

```python
result = await conn.execute_session_context(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY customer_id",
    subject="42",              # per-request tenant value (verified token)
    context_key="tenant_id",
)
```

`execute_session_context(query, *, subject, context_key, max_rows=1000)`
opens one dedicated session and runs two statements on it:
`EXEC sp_set_session_context @key=?, @value=?, @read_only=1` (key and
value are bound parameters, never spliced into SQL), then the query —
which the customer's security-policy predicates filter through
`SESSION_CONTEXT(N'<key>')`.

`@read_only=1` makes the value immutable for the session, so nothing in
the query text can switch tenants mid-call. That immutability also means
**one subject per session**: the driver deliberately acquires a
dedicated, single-use connection (outside the shared pool, which reuses
sessions across callers) and closes it before returning — the context
dies with the session and can never leak into another caller's query.

Refused before anything reaches the database (fail closed):

- a write query, or a SQL Server-specific surface the connector's
  read-only guard blocks — `EXEC`, `BULK INSERT`, `WAITFOR DELAY`, …
  (`ReadOnlyViolationError`);
- a `context_key` that is not a plain identifier like `tenant_id`
  (`ValueError`);
- a `subject` outside `datalic-db-core`'s strict value allow-list
  (`AccessDenied`).

## Licence

Apache-2.0
