# datalic-firebird

Read-only Firebird 3+ connector: RDB$ catalog, MON$ monitoring, read-only transactions.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_firebird import FirebirdConnector

db = FirebirdConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `firebird`.

## Settings

The settings the code reads: `charset`, `client_library`, `database`, `host`, `password`, `port`, `role`, `user`, `username`.

## Licence

Apache-2.0
