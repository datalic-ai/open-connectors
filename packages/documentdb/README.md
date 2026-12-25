# datalic-documentdb

Amazon DocumentDB connector, a thin package over the shared datalic-mongodb driver.

Its code and settings are in [`datalic-mongodb`](../mongodb); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_documentdb import DocumentDBConnector

db = DocumentDBConnector({...})  # settings: see datalic-mongodb
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `documentdb`.


## Licence

Apache-2.0
