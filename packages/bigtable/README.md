# datalic-bigtable

Read-only row-key reads (get, prefix, range scans) over Google Cloud Bigtable.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_bigtable import BigtableConnector

db = BigtableConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `bigtable`.

## Settings

The settings the code reads: `credentials_json`, `emulator_host`, `instance`, `project`.

## Licence

Apache-2.0
