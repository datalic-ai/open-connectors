# datalic-bigquery

Full-featured Google BigQuery connector with cost estimation.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_bigquery import BigQueryConnector

db = BigQueryConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `bigquery`.

## Changing data

These run only when you call or set them. They do not ask first:

- `preview_row_edit` shows the statement for one changed row; `apply_row_edit` runs it.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.
- `prep_copy`, `prep_execute`, `prep_diff` and `prep_commit` clean a copy of a table, then swap it in.

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|-----|------|---------|----------|--------|---------|
| `project` | str | from credentials / ADC | yes | no | GCP project id that runs (and pays for) the queries |
| `dataset` | str | unset | no | no | default dataset; unset lists every dataset of the project |
| `location` | str | `US` | no | no | job location (`US`, `EU` or a region) |
| `credentials_json` | dict | unset | | **yes** | service-account key JSON (give it `roles/bigquery.dataViewer` + `jobUser`) |
| `credentials_path` | str | unset | | no | path to a service-account key file |
| `access_token` | str | unset | | **yes** | user OAuth access token ("Sign in with Google", scope `bigquery` or `cloud-platform`); expires in ~1 h, the host refreshes it |
| `max_bytes_billed` | int | unset | no | no | refuse a query that would bill more bytes than this |

Credentials are tried in that order; with none, Application Default
Credentials are used.

## Policy-Scoped Execution

Two seams enforce an `AccessPolicy` (from `datalic-db-core`) natively:

- `apply_access_policy(obj, policy, available_columns, action=READ,
  subject=None)` — returns a scoped `SELECT`: the column mask becomes
  the projection (backtick-quoted columns, never `SELECT *`), the
  policy's row filters are AND-ed into the `WHERE`. The dataset rides
  in `ObjectRef.schema` (BigQuery's "schema" axis is the dataset) and
  the table is qualified as the whole-path token `` `dataset.table` ``
  — the same form the driver's own reads compose. A row filter may be
  a template carrying the `:subject` placeholder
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
  `SELECT` instead of the base table. `scopes` maps a listed object
  name (`orders`, `sales.orders`, or the fully-qualified
  `` `project.sales.orders` `` form `list_tables` returns) to the
  scoped `SELECT` composed by `apply_access_policy`.

The mechanism is CTE shadowing: each scope becomes a leading CTE named
with the object's leaf name, so every unqualified reference in the query
resolves to the scoped source — a masked column never leaves the driver
and every row filter applies. A query that already starts with `WITH`
gets the scoped CTEs merged in front.

Shapes CTE shadowing cannot cover raise `ValueError` (fail closed, the
SQL is never rewritten):

- a qualified reference to a scoped object — two-part
  (`sales.orders`), three-part (`project.sales.orders`), per-part
  backticked (`` `sales`.`orders` ``), or the backtick-quoted
  whole-path token (`` `project.sales.orders` ``, one token containing
  dots) — any of these would resolve to the base table and bypass the
  shadow;
- a query starting with `WITH RECURSIVE`;
- two scopes that collapse to the same leaf name.

```python
scoped = conn.apply_access_policy(obj, policy, available_columns)
result = await conn.execute_scoped(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
    {"sales.orders": scoped},
)
```

The composed statement runs through the normal `execute` path, so the
read-only guard and `max_rows` truncation still apply.

### Native BigQuery governance (not a per-query seam)

BigQuery has its own governance primitives — row access policies
(`CREATE ROW ACCESS POLICY ... FILTER USING`), authorized views, and
policy tags (column-level access control). All of them key on the
*caller's GCP identity*, and Datalic connects with one service account
for every workspace user, so there is no per-query tenant delegation to
invoke here (nothing like Postgres' per-transaction session-variable
seam). Use the query-level seams above for per-request scoping; native
policies bound to the service account still apply underneath as
defense-in-depth.

## Licence

Apache-2.0
