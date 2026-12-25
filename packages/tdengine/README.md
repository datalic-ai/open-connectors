# datalic-tdengine

Read-only TDengine SQL over REST: super tables, tags, time windows.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_tdengine import TDengineConnector

db = TDengineConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `tdengine`.

## Connection fields

| Field | Required | Default | Meaning |
|---|---|---|---|
| `url` | no | `http://<host>:<port>` | taosAdapter base URL (TDengine Cloud: the REST URL) |
| `host` / `port` | no | `localhost` / `6041` | Used when `url` is absent |
| `database` | yes for catalog | — | Default database; tables may also be named `db.table` |
| `username` / `password` | yes (self-hosted) | `root` / — | Basic auth for `/rest/sql` |
| `token` | TDengine Cloud | — | Sent as `Authorization: Taosd <token>` instead of basic auth |
| `timeout` | no | `30` | Seconds per request |
| `verify_tls` | no | `true` | Verify the server certificate |

## Read-only credentials

Create a user that can only read the database Datalic analyses:

```sql
CREATE USER datalic_ro PASS '<strong password>';
GRANT READ ON <db>.* TO datalic_ro;
```

Do not grant `WRITE` or `ALL`, and do not use `root`. The connector also guards
every statement itself (below), so a misconfigured grant still cannot write.

## Query shape (`execute`)

One SQL string. The guard (token based — TDengine's time-series SQL is not
parseable by the shared sqlglot guard):

- strips comments and blanks string literals / backtick identifiers first;
- refuses more than one statement (`;` anywhere but the end);
- requires the first word to be `SELECT`, `SHOW`, `DESCRIBE` or `DESC`;
- refuses any write/admin keyword anywhere: `INSERT`, `INTO` (so `SELECT … INTO`),
  `UPDATE`, `DELETE`, `CREATE`, `DROP`, `ALTER`, `KILL`, `GRANT`, `REVOKE`, `USE`,
  `RESET`, `BALANCE`, `COMPACT`, `TRIM`, `REDISTRIBUTE`, `SPLIT`, `MERGE`, `FLUSH`,
  `RESTORE`, `SUBSCRIBE`, … (`TRIM` is refused even as a function name — use
  `LTRIM`/`RTRIM`);
- refuses unterminated literals/comments, `#`, control characters, > 20 000 chars.

A `SELECT` without a top-level `LIMIT` is wrapped as
`SELECT * FROM (<query>) LIMIT <max_rows + 1>` so a large result is never pulled whole.

## Catalog mapping

| Datalic | TDengine |
|---|---|
| table | super table (`SUPER TABLE`) or normal table (`TABLE`); child tables are reached through their super table |
| columns | `DESCRIBE` columns then tags (`native_type` ends in `· tag`); the first timestamp column is the key |
| `read_rows` | `ORDER BY <ts> LIMIT … OFFSET …` |
| `analyze_column` | `COUNT`, `COUNT(DISTINCT)` via subquery, `MIN/MAX/AVG/STDDEV` for numbers, top values via `GROUP BY` |

## Licence

Apache-2.0
