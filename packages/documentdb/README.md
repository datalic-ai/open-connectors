# datalic-documentdb

Amazon DocumentDB connector, a thin package over the shared datalic-mongodb driver.

Its code and settings are in [`datalic-mongodb`](../mongodb); this package registers the name.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_documentdb import DocumentDBConnector

db = DocumentDBConnector({...})  # settings: see datalic-mongodb
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `documentdb`.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `uri` | str | unset | Full connection string; overrides host/port/user/password |
| `host` | str | `localhost` | Cluster endpoint |
| `port` | int | `27017` | Port |
| `user` (or `username`) | str | `""` | Login user |
| `password` | str | `""` | Login password |
| `auth_source` | str | `admin` | Auth database |
| `database` | str | `test` | Database to work in |
| `tls` | bool | `True` | TLS on (DocumentDB enforces it; only turn off for local wire-compatible stand-ins) |
| `tls_ca_file` | str | unset | Path to the AWS `global-bundle.pem` |
| `direct_connection` | bool | unset | Forwarded as `directConnection` when present (single-instance tunnels) |
| `sample_size` | int | `100` | Documents sampled for schema inference |

`retryWrites` is not configurable: it is always `False` on DocumentDB.

## Example (real, runnable)

Real DocumentDB is VPC-only and cannot be reached from a laptop, so the
example validates the **wire-compatible path** against MongoDB 7 with
`tls: False`. Against a real cluster you keep the TLS defaults and set
`tls_ca_file`. The stage guard demonstration is DocumentDB logic running
locally — no AWS needed.

```bash
docker compose -p p7wrap-documentdb -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-documentdb -f examples/docker-compose.yml down -v
```

Actual output from a run against `mongo:7` (port 27020):

```
Seeded clinic.admissions with 5 documents
---
registry 'documentdb' -> datalic_mongodb.connector.DocumentDBConnector
version: DocumentDB 7.0 (MongoDB 7.0.26 compatible)
collections: ['admissions']
{'_id': 'oncology', 'avg_los': 8.0}
{'_id': 'cardiology', 'avg_los': 3.0}
{'_id': 'maternity', 'avg_los': 1.0}
stage guard refused: Aggregation stage '$unionWith' is not supported by Amazon DocumentDB 5.0 (AWS supported-operations table). Rewrite the pipeline without this stage — for example, split a $facet into separate aggregations, or replace $sortByCount with $group + $sort.
```

## Licence

Apache-2.0
