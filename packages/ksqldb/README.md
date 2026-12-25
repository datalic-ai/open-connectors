# datalic-ksqldb

Read-only pull and bounded push queries over Kafka streams and tables through a ksqlDB server.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_ksqldb import KsqlDBConnector

db = KsqlDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `ksqldb`.

## Connection fields

| Field | Type | Required | Notes |
|---|---|---|---|
| `url` | string | yes | The ksqlDB server, e.g. `http://localhost:8088` or the Confluent Cloud ksqlDB endpoint |
| `username` | string | no | Basic auth user (Confluent Cloud: the ksqlDB API key) |
| `password` | string | no | Basic auth password (Confluent Cloud: the API secret) |
| `verify_tls` | bool | no | Check the server's TLS certificate (default `true`) |
| `timeout` | int | no | Seconds per request (default 30) |
| `push_seconds` | int | no | Wall-clock cap for a push query, in seconds (default 20) |

## Limitations

- Counting and column analysis scan with a pull query; above 50,000 rows they
  are refused rather than guessed.
- Pull queries on a table need the table to be materialized (created with
  `CREATE TABLE ... AS SELECT`) or table scans enabled on the server (the
  default since ksqlDB 0.23).
- Access policies (column masks, row filters) are not enforced by this driver;
  a governed connection on `ksqldb` is refused (fail closed).

## Licence

Apache-2.0
