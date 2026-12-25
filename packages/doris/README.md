# datalic-doris

Apache Doris connector, a thin package over the shared datalic-mysql driver.

Its code and settings are in [`datalic-mysql`](../mysql); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_doris import DorisConnector

db = DorisConnector({...})  # settings: see datalic-mysql
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `doris`.


## Licence

Apache-2.0
