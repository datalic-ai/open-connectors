# datalic-lancedb

Read-only vector, full-text and scan queries.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_lancedb import LanceDBConnector

db = LanceDBConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `lancedb`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `uri` | str | — | Local directory, `s3://bucket/path`, `gs://…`, `az://…`, or `db://<project>` for LanceDB Cloud. |
| `api_key` / `region` / `host_override` | str | — | LanceDB Cloud credentials and endpoint. |
| `storage_options` | dict | — | Object-store credentials / settings passed to LanceDB. |
| `vector_column` | str | — | Column `vector_search` uses when a table has several vector columns. |
| `metric` | str | table default | `l2`, `cosine`, `dot` or `hamming` for `vector_search`. |

## Licence

Apache-2.0
