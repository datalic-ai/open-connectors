# datalic-db2

Read-only IBM Db2 (LUW) connector: SYSCAT catalog, MON_GET monitoring.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_db2 import Db2Connector

db = Db2Connector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `db2`.

## Connection fields

| Field | Required | Default | Notes |
|---|---|---|---|
| `host` | yes | `localhost` | |
| `port` | no | `50000` | |
| `database` | yes | | Db2 database name (Db2 connects per database) |
| `username` / `user` | yes | | |
| `password` | yes | | |
| `schema` | no | the user name, upper-cased | default schema for unqualified table names |
| `current_schema` | no | | sets `CURRENTSCHEMA` on the connection |
| `ssl` | no | `false` | `SECURITY=SSL` |
| `ssl_server_certificate` | no | | path to the server's CA certificate |

`;`, `{` and `}` are refused in every connection field (they would inject
extra connection-string keywords).

## Licence

Apache-2.0
