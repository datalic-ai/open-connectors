# datalic-vespa

Read-only YQL search, grouping and nearest-neighbor.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_vespa import VespaConnector

db = VespaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `vespa`.

## Settings

The settings the code reads: `application`, `cert`, `config_url`, `key`, `rank_profile`, `schemas`, `timeout`, `token`, `url`, `vector_field`, `vector_input`, `verify_tls`.

## Licence

Apache-2.0
