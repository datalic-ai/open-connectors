# datalic-spark

Spark Thrift Server / Spark Connect connector, a thin package over the shared datalic-hive driver.

Its code and settings are in [`datalic-hive`](../hive); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_spark import SparkConnector

db = SparkConnector({...})  # settings: see datalic-hive
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `spark`.


## Licence

Apache-2.0
