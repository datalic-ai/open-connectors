# datalic-victoriametrics

Read-only MetricsQL: metrics, labels, instant and range queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_victoriametrics import VictoriaMetricsConnector

db = VictoriaMetricsConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `victoriametrics`.

## Settings

The settings the code reads: `bearer_token`, `lookback`, `password`, `tenant`, `timeout`, `url`, `username`, `verify_tls`.

## Licence

Apache-2.0
