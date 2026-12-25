# datalic-hive

Read-only HiveServer2 family connector (Hive, Spark Thrift Server, optional Spark Connect).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_hive import HiveConnector

db = HiveConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `hive`.

## Connection fields

| Field | Default | Notes |
|---|---|---|
| `host` | `localhost` | HiveServer2 / Spark Thrift Server host |
| `port` | `10000` (`15002` for Spark Connect) | |
| `user` | — | Session user (SASL PLAIN user for `NONE`) |
| `password` | — | Only for `LDAP` / `CUSTOM` auth, or HTTP transport basic auth |
| `auth` | `NONE` (`LDAP` if a password is given) | `NONE` · `NOSASL` · `LDAP` · `CUSTOM` · `KERBEROS` |
| `kerberos_service_name` | `hive` | `KERBEROS` only (needs a ticket in the process's credential cache) |
| `transport_mode` | `binary` | `binary` or `http` (`hive.server2.transport.mode=http`) |
| `use_ssl` | `false` | `http` mode → https; Spark Connect → `use_ssl=true` |
| `ssl_cert` | — | `http` mode: `CERT_NONE` / `CERT_OPTIONAL` / `CERT_REQUIRED` |
| `schema` | `default` | Default database for browse / preview / profiling |
| `configuration` | `{}` | Extra HiveServer2 session conf (operator-set, never user query text) |
| `transport` | `thrift` | `spark` key only: `thrift` or `connect` |
| `token` | — | Spark Connect bearer token (implies TLS) |

## Licence

Apache-2.0
