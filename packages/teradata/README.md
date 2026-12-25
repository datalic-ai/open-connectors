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

## Connection fields

| Field | Required | Default | Notes |
|---|---|---|---|
| `host` | yes | `localhost` |  |
| `port` | no | `1025` |  |
| `username` / `user` | yes |  |  |
| `password` | yes |  |  |
| `database` | no | the user name | default database (Teradata's schema) |
| `logmech` | no |  | `TD2` / `LDAP` / `KRB5` / `JWT` ... |
| `encrypt_data` | no | `true` |  |
| `sslmode` | no |  | `DISABLE` / `ALLOW` / `PREFER` / `REQUIRE` / `VERIFY-CA` / `VERIFY-FULL` |

## Licence

Apache-2.0
