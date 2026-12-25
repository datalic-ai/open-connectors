# datalic-solr

Read-only search, JSON facets and dense-vector kNN.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_solr import SolrConnector

db = SolrConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `solr`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | str | — | Base URL, e.g. `https://solr.example.com:8983` (a trailing `/solr` is accepted). Overrides the next keys. |
| `scheme` / `host` / `port` | str / str / int | `http` / `localhost` / `8983` | Used when `url` is not set. |
| `username` / `password` | str | — | Basic-auth credentials of a **read-only** user (see below). |
| `token` | str | — | Bearer token instead (JWT auth plugin). |
| `collections` | list[str] | — | Collections to show when listing is not permitted. |
| `unique_key` | str | `id` | The schema's uniqueKey (marks the primary-key column). |
| `vector_field` | str | — | Vector field for `vector_search` when a collection has several. |
| `timeout` | int (s) | `60` | Request timeout. |
| `verify_tls` | bool | `true` | TLS certificate verification. |

## Setting up a read-only user

With the Basic Authentication and Rule-Based Authorization plugins
(`security.json`), give Datalic a user whose role holds only the predefined
read permissions:

```json
{
  "authentication": {"class": "solr.BasicAuthPlugin", "blockUnknown": true,
                     "credentials": {"datalic": "<hash> <salt>"}},
  "authorization": {"class": "solr.RuleBasedAuthorizationPlugin",
    "user-role": {"datalic": ["reader"]},
    "permissions": [
      {"name": "read", "role": "reader"},
      {"name": "schema-read", "role": "reader"},
      {"name": "collection-admin-read", "role": "reader"},
      {"name": "health", "role": "reader"},
      {"name": "all", "role": "admin"}
    ]}
}
```

(`bin/solr auth enable` creates the file; add the user with the
Authentication API.) `read` covers `/select`; `schema-read` covers schema
listing; `collection-admin-read` covers `LIST` / `CLUSTERSTATUS`. Do not grant
`update`, `config-edit`, `schema-edit`, `collection-admin-edit` or
`core-admin-edit`. Order matters: the catch-all `all` rule goes last.

## Licence

Apache-2.0
