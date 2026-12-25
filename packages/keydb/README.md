# datalic-keydb

KeyDB connector, a thin package over the shared datalic-redis driver.

Its code and settings are in [`datalic-redis`](../redis); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_keydb import KeyDBConnector

db = KeyDBConnector({...})  # settings: see datalic-redis
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `keydb`.


## Licence

Apache-2.0
