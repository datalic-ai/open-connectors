# datalic-questdb

Read-only time-series SQL connector over the QuestDB HTTP API.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_questdb import QuestDBConnector

db = QuestDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `questdb`.

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|---|---|---|---|---|---|
| `host` | str | `localhost` | yes (unless `url`) | no | QuestDB host |
| `port` | int | `9000` | no | no | HTTP port (REST + web console) |
| `tls` | bool | `false` | no | no | Use `https` |
| `url` | str | — | no | no | Full base URL; overrides host/port/tls |
| `username` | str | — | no | no | HTTP basic-auth user (`http.user`, or an Enterprise user) |
| `password` | str | — | no | yes | HTTP basic-auth password |
| `token` | str | — | no | yes | Enterprise REST bearer token (instead of user/password) |
| `verify_tls` | bool | `true` | no | no | Verify the server certificate |
| `timeout_seconds` | int | `30` | no | no | HTTP timeout; also sent as `Statement-Timeout` when a call passes one |
| `database` | str | `qdb` | no | no | Display name for the single QuestDB database |

## Read-only setup on the server

Defence in depth — run the HTTP endpoint read-only so even a guard bug cannot write:

```ini
# server.conf (or env QDB_HTTP_SECURITY_READONLY=true)
http.security.readonly=true
```

Open source: give the connection its own `http.user` / `http.password` and
set `http.security.readonly=true` on the instance (or a replica) it reads.
QuestDB Enterprise:

```sql
CREATE USER datalic_ro WITH PASSWORD '<secret>';
GRANT HTTP TO datalic_ro;
GRANT SELECT ON ALL TABLES TO datalic_ro;
```

## Limitations

- No random sampling clause in QuestDB; `sample()` returns the latest rows.
- `min`/`max` in `analyze_column` are reported for numeric and time columns only.
- PG-wire / ILP are not used; the HTTP port must be reachable.

## Licence

Apache-2.0
