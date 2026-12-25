# datalic-lancedb

Read-only vector, full-text and scan queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_lancedb import LanceDBConnector

db = LanceDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `lancedb`.

## Settings

The settings the code reads: `metric`, `uri`, `vector_column`.

## Licence

Apache-2.0
