# datalic-athena

Amazon Athena connector on the native AWS API (start/poll/fetch), Presto/Trino SQL dialect.

**It only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_athena import AthenaConnector

db = AthenaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `athena`.

## Settings

The settings the code reads: `access_key`, `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, `catalog`, `database`, `endpoint_url`, `output_location`, `poll_interval_seconds`, `region`, `secret_key`, `session_token`, `workgroup`.

## Licence

Apache-2.0
