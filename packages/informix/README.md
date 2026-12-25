# datalic-informix

Read-only IBM Informix connector over DRDA (ibm_db, no Client SDK).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_informix import InformixConnector

db = InformixConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `informix`.

## Connection fields

| Field | Required | Default | Notes |
|---|---|---|---|
| `host` | yes | `localhost` |  |
| `port` | no | `9089` | the DRDA listener, not the SQLI port 9088 |
| `database` | yes |  | database name |
| `username` / `user` | yes |  |  |
| `password` | yes |  |  |
| `schema` | no | the user name | owner whose tables are listed by default |
| `ssl` | no | `false` | `SECURITY=SSL` |
| `ssl_server_certificate` | no |  | CA certificate path |
| `page_size` | no | `2048` | page size used to turn `npused` into bytes |

## Licence

Apache-2.0
