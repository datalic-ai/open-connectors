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

## Settings

The settings the code reads: `api_key`, `embedder`, `host`, `indexes`, `port`, `scheme`, `timeout`, `url`, `verify_tls`.

## Licence

Apache-2.0
