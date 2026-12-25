# datalic-algolia

Read-only keyword search and facets.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_algolia import AlgoliaConnector

db = AlgoliaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `algolia`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `app_id` | str | — | Application ID. |
| `api_key` | str | — | A **search-only** or secured API key (see below). Never the Admin API key. |
| `indexes` | list[str] | — | Indices to show when the key lacks `listIndexes`. |
| `host` | str | `https://<app_id>-dsn.algolia.net` | Override the host (the DSN host serves reads only). |
| `timeout` | int (s) | `30` | Request timeout. |

## Setting up a read-only key

Use the dashboard's **Search-Only API Key**, or create a dedicated key under
*Settings → API Keys* with ACL `search` (add `browse` for the `browse` op,
`listIndexes` for listing indices and `settings` for facetable / searchable
roles in `describe_table`). Restrict it to the indices Datalic may read
(`indexes` on the key). For row-level limits, generate a **secured API key**
from it (`generateSecuredApiKey(parentKey, {"restrictIndices": [...],
"filters": "..."})` in any Algolia client): its embedded filters are enforced
by Algolia and cannot be removed by a query.

None of these ACLs (`search`, `browse`, `listIndexes`, `settings`) can write.

## Licence

Apache-2.0
