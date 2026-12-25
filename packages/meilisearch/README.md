# datalic-meilisearch

Read-only keyword, facet and vector search.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_meilisearch import MeilisearchConnector

db = MeilisearchConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `meilisearch`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | str | — | Full endpoint, e.g. `https://ms-xxxx.meilisearch.io` or `http://localhost:7700`. Overrides `scheme`/`host`/`port`. |
| `scheme` / `host` / `port` | str / str / int | `http` / `localhost` / `7700` | Used when `url` is not set. |
| `api_key` | str | — | A **read-only** API key (see below). Never the master key. |
| `indexes` | list[str] | — | Index uids to show when the key may not list indexes. |
| `embedder` | str | — | Embedder for `vector_search` when an index has several. |
| `timeout` | int (s) | `60` | Request timeout. |
| `verify_tls` | bool | `true` | TLS certificate verification. |

## Setting up a read-only key

Meilisearch keys carry an explicit list of allowed actions. Create one with
the master key that can only read:

```bash
curl -X POST "$MEILI_URL/keys" -H "Authorization: Bearer $MEILI_MASTER_KEY" \
  -H 'Content-Type: application/json' --data '{
    "name": "datalic-read",
    "actions": ["search", "documents.get", "indexes.get", "settings.get", "stats.get", "version"],
    "indexes": ["*"],
    "expiresAt": null
  }'
```

Restrict `indexes` to the uids Datalic should see. The built-in **Default
Search API Key** (actions: `search` only) also works: searching, facets,
vector search, `count_rows`, `sample` and `analyze_column` run on it, but it
cannot list indexes or read settings — set `indexes` in the config, and expect
`describe_table` / `get_database_stats` to be refused by the server.

## Licence

Apache-2.0
