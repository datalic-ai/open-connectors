# datalic-delta

Read-only DuckDB SQL over Delta tables (local, S3, GCS, Azure) with deltalake (delta-rs) metadata.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_delta import DeltaConnector

db = DeltaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `delta`.

## Settings

The settings the code reads: `extension_directory`, `max_files`, `memory_limit`, `root`, `storage`, `tables`, `threads`.

## Licence

Apache-2.0
