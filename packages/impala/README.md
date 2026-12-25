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

## Connection fields

| Field | Default | Notes |
|---|---|---|
| `host` | `localhost` | An impalad (coordinator) host |
| `port` | `21050` | Impala's HiveServer2 port (`28000` for HTTP transport) |
| `user` | — | Session user |
| `password` | — | LDAP password (turns `auth` to `LDAP`) |
| `auth` | `NOSASL` (`LDAP` if a password is given) | `NOSASL` · `NONE` · `LDAP` · `KERBEROS` |
| `kerberos_service_name` | `impala` | `KERBEROS` only |
| `transport_mode` | `binary` | `binary` or `http` |
| `use_ssl` | `false` | TLS (HTTP transport → https) |
| `schema` | `default` | Default database for browse / preview / profiling |
| `configuration` | `{}` | Impala query options for the session, e.g. `{"MEM_LIMIT": "2g"}` |

## Differences from Hive

- Paging is `LIMIT n OFFSET m`; Impala refuses OFFSET without ORDER BY, so a
  page past the first is ordered by its first column unless a sort is chosen.
- `get_version` reads `impalad version x.y.z` from `version()`.
- The read guard parses Impala SQL as HiveQL (sqlglot has no Impala dialect).
  `INSERT`, `UPSERT`, `LOAD DATA`, `COMPUTE STATS`, `INVALIDATE METADATA`,
  `REFRESH` and `SET` are refused.
- Row counts come from `DESCRIBE FORMATTED` (after `COMPUTE STATS`), else an
  exact `COUNT(*)`.

Access policies (column masks, row filters) are not enforced by this driver;
a governed connection on `impala` is refused (fail closed). Give the Datalic
user `SELECT` only (Apache Ranger or Sentry).

## Licence

Apache-2.0
