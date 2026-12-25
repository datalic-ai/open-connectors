# datalic-typesense

Read-only keyword, facet and vector search.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_typesense import TypesenseConnector

db = TypesenseConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `typesense`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | str | — | Full endpoint, e.g. `https://xxx.a1.typesense.net:443`. Overrides the next keys. |
| `protocol` / `host` / `port` / `path` | str / str / int / str | `http` / `localhost` / `8108` / `""` | Used when `url` is not set. |
| `api_key` | str | — | A **read-only** key (see below). Never the bootstrap admin key. |
| `collections` | list[str] | — | Collection names to show when the key may not list collections. |
| `vector_field` | str | — | Vector field for `vector_search` when a collection has several. |
| `timeout` | int (s) | `60` | Request timeout. |
| `verify_tls` | bool | `true` | TLS certificate verification. |

## Setting up a read-only key

Typesense keys carry explicit actions and collections. With the admin key,
create a key that can search and read schemas, nothing else:

```bash
curl "$TS_URL/keys" -X POST -H "X-TYPESENSE-API-KEY: $TS_ADMIN_KEY" \
  -H 'Content-Type: application/json' -d '{
    "description": "datalic read",
    "actions": ["documents:search", "collections:get", "collections:list"],
    "collections": ["products", "articles"]
  }'
```

For tighter scoping, create a **search-only parent key** (`"actions":
["documents:search"]`) and hand Datalic a **scoped search key** generated from
it (`client.keys().generate_scoped_search_key(parent, {"filter_by": "...",
"exclude_fields": "..."})` in any Typesense client). Embedded parameters are
enforced by the server and cannot be overridden by the query. A search-only or
scoped key cannot list collections or read schemas: set `collections` (and
`vector_field` for vector search) in the config; `list_tables` needs
`collections:list`; `describe_table` and `analyze_column` need
`collections:get`.

## Licence

Apache-2.0
