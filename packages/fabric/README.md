# datalic-fabric

A thin package over the shared datalic-sqlserver driver.

Its code and settings are in [`datalic-sqlserver`](../sqlserver); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_fabric import FabricConnector

db = FabricConnector({...})  # settings: see datalic-sqlserver
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `fabric`.


## Licence

Apache-2.0
