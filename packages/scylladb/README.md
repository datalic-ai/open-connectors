# datalic-scylladb

ScyllaDB connector, a thin package over the shared datalic-cassandra driver.

Its code and settings are in [`datalic-cassandra`](../cassandra); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_scylladb import ScyllaDBConnector

db = ScyllaDBConnector({...})  # settings: see datalic-cassandra
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `scylladb`.


## Licence

Apache-2.0
