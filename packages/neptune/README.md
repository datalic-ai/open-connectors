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

## Connection fields

| Key | Type | Default | Required | Secret | Meaning |
|---|---|---|---|---|---|
| `endpoint` | str | — | one of endpoint/host | no | `https://<cluster>.cluster-xxx.<region>.neptune.amazonaws.com:8182` (use the **reader** endpoint) |
| `host` | str | `localhost` | no | no | Used when `endpoint` is absent |
| `port` | int | `8182` | no | no | Used when `endpoint` is absent |
| `use_ssl` | bool | `true` | no | no | Used when `endpoint` is absent |
| `language` | `opencypher` \| `gremlin` | `opencypher` | no | no | Default for string payloads and for catalog/profile queries |
| `iam_auth` | bool | `false` | no | no | SigV4-sign requests (service `neptune-db`); needs extra `iam` (botocore) |
| `region` | str | — | with `iam_auth` | no | AWS region |
| `aws_access_key_id` | str | default credential chain | no | yes | Explicit credentials (else env / profile / instance role) |
| `aws_secret_access_key` | str | default credential chain | no | yes | Secret for `aws_access_key_id` |
| `aws_session_token` | str | — | no | yes | Session token for temporary credentials |
| `verify_ssl` | bool | `true` | no | no | |
| `timeout_seconds` | float | `30` | no | no | |
| `sample_size` | int | `100` | no | no | Elements sampled by `describe_table` |

## Licence

Apache-2.0
