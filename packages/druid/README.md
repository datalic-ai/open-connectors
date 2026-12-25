# datalic-druid

Read-only Druid SQL over the HTTP API: datasources, columns, segments stats, profiling.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_druid import DruidConnector

db = DruidConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `druid`.

## Connection fields

| Field | Required | Default | Meaning |
|---|---|---|---|
| `host` | yes | `localhost` | Router (recommended) or broker host |
| `port` | no | `8888` | Router port; a broker is usually `8082` |
| `scheme` | no | `http` | `http` or `https` |
| `user` / `password` | no | — | Basic-auth credentials (druid-basic-security extension) |
| `verify_ssl` | no | `true` | Verify the TLS certificate |
| `schema` | no | `druid` | Default schema (`druid` holds datasources; also `lookup`, `view`, `sys`, `INFORMATION_SCHEMA`) |
| `timeout_seconds` | no | `120` | Druid query-context `timeout` per request |
| `context` | no | `{}` | Extra Druid query-context keys sent with every query |

## Licence

Apache-2.0
