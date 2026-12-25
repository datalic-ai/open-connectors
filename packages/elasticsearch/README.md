# Datalic connector for Elasticsearch

Reads Elasticsearch: searches and aggregations in Query DSL, indexes and their fields, column statistics, vector and hybrid search.

**`execute` only reads.** Only the search and mapping APIs are called. A query must name its index; system indexes and `*` are refused. Also connect with a database user that has read-only rights: that is the protection that
does not depend on this code.

## Example

```python
import asyncio

from datalic_elasticsearch import ElasticsearchConnector


async def main():
    db = ElasticsearchConnector({"host": "127.0.0.1", "port": 29200, "scheme": "http"})
    await db.connect()
    try:
        for index in await db.list_tables():
            print(index["name"])
        found = await db.execute({"index": "orders", "query": {"term": {"customer": "Ana"}}})
        print(found.row_count)
    finally:
        await db.disconnect()


asyncio.run(main())
```

`docker compose up -d` and `python tests/live/seed.py` at the root of this repository start and fill the database that
the example uses.

## Settings

| Setting | Meaning |
|---|---|
| `host`, `port`, `scheme` | Where to connect |
| `user`, `password` | Basic sign-in |
| `api_key` | Used instead of a password |
| `cloud_id` | For Elastic Cloud |
| `verify_certs`, `timeout` | Connection details |

## Changing data

These run only when you call or set them. They do not ask first:

- `preview_row_edit` shows the statement for one changed row; `apply_row_edit` runs it.
- `write_new`, `write_replace` and `write_in_place` write a table; the last two keep a backup.
- `prep_copy`, `prep_execute`, `prep_diff` and `prep_commit` clean a copy of a table, then swap it in.

## Access policies (governed reads)

The connector implements the two `datalic-db-core` access-policy seams, so a
host can enforce per-index column masks and row filters natively — wrap,
don't parse.

### `apply_access_policy(obj, policy, available_columns, action=READ, subject=None)`

Returns the native scope for one index:

```python
{
    # ES query clauses AND-ed into the search's bool.filter list ([] = none).
    "filter": [{"term": {"tenant_id": "t-42"}}, ...],
    # Visible fields, applied as the _source INCLUSION list — a denied
    # field is never named, so it never comes back.
    "source_includes": ["_id", "name", "email", "score"],
}
```

- Each policy row filter is a JSON document — one Elasticsearch query
  clause. All of them AND under `bool.filter`.
- A filter may carry the `":subject"` placeholder as a value; the verified
  per-request subject is bound structurally into the parsed document (string
  values only, any nesting depth — keys never substituted).
- Fail-closed (`AccessDenied`): denied read, fully-masked index, non-JSON /
  non-object row filter, templated filter with no (or an unsafe) subject,
  and a policy that masks `_id` — `_id` is hit metadata outside `_source`,
  so the mask cannot suppress it.

### `execute_scoped(query, scopes, *, max_rows=1000)`

Runs a Query DSL payload with every read of a scoped index resolved through
its scope. `scopes` maps a listed index name to the scope above. The user's
query is wrapped —

```python
{"bool": {"must": [<user query or match_all>], "filter": [<scope clauses>]}}
```

— and `_source` is forced to the scope's visible fields (overriding, never
merging, any caller `_source`). Aggregations pass through and inherit the
filtered query context. The composed request runs through `execute()`, so
index guards and `max_rows` sizing behave like an unscoped read.

Refused (`ValueError`, fail closed):

- multi-index targets touching a scoped index — comma lists, name lists,
  wildcard patterns, `_all` — unless every matched name IS the single
  scoped target;
- body features the `_source` mask cannot cover or that detach from the
  wrapped search: `script_fields`, `stored_fields`, `fields`,
  `docvalue_fields`, `runtime_mappings`, `pit`, `scroll`;
- any other body key outside the plain-search shape (unclassifiable
  payloads are refused, not guessed at);
- nested sub-search references (terms-lookup `index` / `indices` keys at
  any depth) naming a scoped index — even when the main target is unscoped.

### Native alternatives

For defense in depth (or instead of driver-side scoping), Elasticsearch has
first-class server-side controls:

- **Document- and field-level security (DLS/FLS)** on roles — the cluster
  itself filters documents and strips fields, regardless of client.
- **Filtered aliases** — an alias with a baked-in filter; point tenants at
  the alias, never the raw index.
- **Index-per-tenant** — physical isolation; grant each tenant's credentials
  access to only their indices.
- **Per-tenant API keys** with restricted role descriptors — scoped
  credentials minted per tenant, revocable independently.

Driver-side scoping composes with all of these; prefer server-side controls
as the hard boundary when the cluster is shared.

## Licence

Apache-2.0
