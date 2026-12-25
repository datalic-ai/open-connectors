# datalic-pinot

Read-only Pinot SQL over the broker HTTP API, metadata from the controller REST API.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_pinot import PinotConnector

db = PinotConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `pinot`.


## Licence

Apache-2.0
