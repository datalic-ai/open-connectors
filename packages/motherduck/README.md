# datalic-motherduck

A thin package over the shared datalic-duckdb driver.

Its code and settings are in [`datalic-duckdb`](../duckdb); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_motherduck import MotherDuckConnector

db = MotherDuckConnector({...})  # settings: see datalic-duckdb
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `motherduck`.


## Licence

Apache-2.0
