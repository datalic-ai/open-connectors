# Datalic connector for DuckDB

Reads a DuckDB file, or CSV and Parquet files in folders you allow: queries, tables and columns, column statistics and text search.

**`execute` only reads when `read_only` is set.** The statement is parsed and refused unless it is a single read, and the file is opened read-only. Reading other files is refused outside the folders in `file_roots`. Also connect with a database user that has read-only rights: that is the protection that
does not depend on this code.

## Example

```python
import asyncio

from datalic_duckdb import DuckDBConnector


async def main():
    db = DuckDBConnector({"path": "shop.duckdb", "schema": "main", "read_only": True})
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
| `schema` | Schema to list |
| `read_only` | Set it to `True` unless you want to write |
| `file_roots` | Folders whose files a query may read |

## Changing data

These run only when you call or set them. They do not ask first:

- **The file is opened for writing unless you set `read_only` to `True`**, and `execute` then runs writes too.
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

The mechanism is CTE shadowing: each scope becomes a leading CTE named
with the object's leaf name, so every unqualified reference in the query
resolves to the scoped source — a masked column never leaves the driver
and every row filter applies. A query that already starts with `WITH`
gets the scoped CTEs merged in front. The composed statement runs
through the normal `execute` path — `max_rows` truncation applies, and
a connection opened with `read_only=True` keeps DuckDB's engine-level
write protection.

Shapes CTE shadowing cannot cover raise `ValueError` (fail closed, the
SQL is never rewritten):

- a qualified reference to a scoped object — schema-qualified
  (`main.orders`, `"main"."orders"`) or attached-catalog three-part
  (`db.main.orders`) — it would resolve to the base table and bypass
  the shadow;
- a query starting with `WITH RECURSIVE`;
- two scopes that collapse to the same leaf name.

```python
scoped = conn.apply_access_policy(obj, policy, available_columns, subject="t1")
result = await conn.execute_scoped(
    "SELECT customer_id, SUM(total) FROM orders GROUP BY 1",
    {"main.orders": scoped},
)
```

### Hard isolation alternative: file-per-tenant

DuckDB is an embedded, file-backed engine, so the strongest tenant
isolation needs no policy at all: give each tenant their own
`.duckdb` file (one database per tenant) and open the connector on
that tenant's path. This is extremely common for analytics extracts —
the tenant's connection physically cannot see another tenant's data,
and no query shape can bypass it. Use the policy seams above when
tenants share one database file (or when column masking is needed
within a tenant); use file-per-tenant when the workload allows a
clean per-tenant extract.

## Search: by words, and by meaning

**By words** goes through DuckDB's `fts` extension when it loads and the table
has a BM25 index. Neither is something this driver can assume, so the mode is
*detected* per connection, and a connection where the extension will not load
reports an **unranked scan** instead of pretending to rank.

**By meaning** needs no extension at all: DuckDB computes distance between two
lists of numbers as a built-in. So `search_vector` is native here, and this
driver declares `VECTOR_SEARCH_MODE = native` — **correcting db-core's shared
table upward**. The shared table says `none` for DuckDB because it only knows
about the `vss` extension, which is a per-build fact a control plane cannot see.
Upward is the only safe direction: promising a capability a connection lacks
produces plans it cannot honour, while under-promising costs a fallback that
still answers.

```python
rows = await connector.search_vector(
    obj, query_vector, policy, available_columns, "embedding", top_k=10,
)
```

The caller arrives with a query vector already. **This package has no notion of
computing an embedding**, and no code path that could send a row anywhere to be
embedded.

Governance is the same as every other read, by construction rather than by a
second pass: the search runs inside the policy-scoped projection, so row filters
apply and masked columns come back masked. On top of that, the search is
**refused outright** when the embedding column itself is denied or masked —
ranking by distance in a column you may not read still tells you what is in it,
and a masked embedding produces distances that are noise presented as relevance.

**The score is a distance, and the result says so.** Smaller is better here;
bigger is better on the lexical path that shares the same `_datalic_score`
column. A consumer that sorted a distance descending would put the least
relevant rows on top with no way to notice, so the metadata carries
`score_kind: "distance"`.

A query vector whose width does not match the column comes back with a message
naming the widths — that is the commonest real mistake, embeddings from one model
searched with a vector from another, and a raw dialect error would not say so.

## Licence

Apache-2.0
