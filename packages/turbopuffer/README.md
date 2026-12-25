# datalic-turbopuffer

Read-only vector, BM25 and aggregate queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_turbopuffer import TurbopufferConnector

db = TurbopufferConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `turbopuffer`.

## Settings

The settings the code reads: `api_key`, `base_url`, `namespace_prefix`, `namespaces`, `region`, `timeout`.

## Licence

Apache-2.0
