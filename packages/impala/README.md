# datalic-impala

Read-only Impala SQL over HiveServer2, a thin package over the shared datalic-hive driver.

Its code and settings are in [`datalic-hive`](../hive); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_impala import ImpalaConnector

db = ImpalaConnector({...})  # settings: see datalic-hive
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `impala`.


## Licence

Apache-2.0
