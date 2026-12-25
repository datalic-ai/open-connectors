# datalic-neptune

Read-only Amazon Neptune connector: openCypher + Gremlin over HTTPS, optional IAM SigV4.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_neptune import NeptuneConnector

db = NeptuneConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `neptune`.

## Settings

The settings the code reads: `aws_access_key_id`, `aws_region`, `aws_secret_access_key`, `aws_session_token`, `endpoint`, `host`, `iam_auth`, `language`, `port`, `region`, `sample_size`, `ssl`, `timeout_seconds`, `url`, `use_ssl`, `verify_ssl`.

## Licence

Apache-2.0
