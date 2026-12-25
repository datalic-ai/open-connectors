# datalic-vespa

Read-only YQL search, grouping and nearest-neighbor.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_vespa import VespaConnector

db = VespaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `vespa`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | str | `http://localhost:8080` | Container (query) endpoint, e.g. `https://<id>.<app>.<tenant>.aws-us-east-1c.z.vespa-app.cloud`. |
| `token` | str | — | Vespa Cloud data-plane token (sent as a Bearer token). |
| `cert` / `key` | str | — | Paths of a data-plane mTLS certificate and key (Vespa Cloud). |
| `schemas` | list[str \| {name, fields}] | — | Schemas to expose (and optionally their field list). |
| `config_url` | str | — | Config server, e.g. `http://localhost:19071`, for schema discovery. |
| `application` | dict | `default`/`prod`/`default`… | Tenant / application / environment / region / instance for the config-server path. |
| `vector_field` / `vector_input` / `rank_profile` | str | `embedding` / `q` / `semantic` | What `vector_search` uses: the tensor field, the query input name and a rank profile that declares `query(<input>)` and ranks by `closeness(field, <vector_field>)`. |
| `timeout` | int (s) | `60` | Request timeout. |

## Licence

Apache-2.0
