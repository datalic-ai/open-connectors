# datalic-saphana

Read-only SAP HANA connector: SYS catalog views, M_ monitoring, read-only transactions.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_saphana import SapHanaConnector

db = SapHanaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `saphana`.

## Connection fields

| Field | Required | Default | Notes |
|---|---|---|---|
| `host` | yes | `localhost` |  |
| `port` | no | `30015` | SQL port of the tenant (HANA Cloud: `443`) |
| `username` / `user` | yes |  |  |
| `password` | yes |  |  |
| `database_name` | no |  | tenant name when connecting through the system DB port |
| `schema` | no | the user name, upper-cased | default schema (`currentSchema`) |
| `encrypt` | no | `true` | TLS |
| `ssl_validate_certificate` | no | `true` |  |

## Licence

Apache-2.0
