# datalic-turbopuffer

Read-only vector, BM25 and aggregate queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_turbopuffer import TurbopufferConnector

db = TurbopufferConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `turbopuffer`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `api_key` | str | — | turbopuffer API key (see below). |
| `region` | str | `gcp-us-central1` | Region; the base URL is `https://<region>.turbopuffer.com`. |
| `base_url` | str | — | Override the base URL entirely. |
| `namespaces` | list[str] | — | Namespaces to expose (skips listing). |
| `namespace_prefix` | str | — | Only list namespaces with this prefix. |
| `timeout` | int (s) | `60` | Request timeout. |

## Licence

Apache-2.0
