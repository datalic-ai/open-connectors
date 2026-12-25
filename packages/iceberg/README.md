# datalic-iceberg

Read-only DuckDB SQL over Iceberg tables from REST / Glue / Hive / SQL catalogs.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_iceberg import IcebergConnector

db = IcebergConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `iceberg`.

## Settings

The settings the code reads: `catalog`, `extension_directory`, `max_tables`, `memory_limit`, `name`, `namespaces`, `storage`, `threads`.

## Licence

Apache-2.0
