# datalic-teradata

Read-only Teradata Vantage connector: DBC views, DBQL slow queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_teradata import TeradataConnector

db = TeradataConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `teradata`.

## Settings

The settings the code reads: `database`, `encrypt_data`, `host`, `password`, `port`, `schema`, `user`, `username`.

## Licence

Apache-2.0
