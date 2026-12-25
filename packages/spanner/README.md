# datalic-spanner

Read-only Google Cloud Spanner connector (GoogleSQL and PostgreSQL-interface databases).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_spanner import SpannerConnector

db = SpannerConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `spanner`.

## Connection fields

| Field | Type | Required | Notes |
|---|---|---|---|
| `project` | string | yes | Google Cloud project id that owns the instance |
| `instance` | string | yes | Spanner instance id |
| `database` | string | yes | Database id |
| `service_account_info` | dict | no | Service-account key (the JSON file's contents) |
| `service_account_file` | string | no | Path to a service-account key file |
| `access_token` | string | no | A user OAuth access token (expires after about an hour) |
| `database_role` | string | no | Fine-grained access control role to read as |
| `emulator_host` | string | no | The Cloud Spanner emulator's gRPC address, e.g. `localhost:9010` (no credentials) |

With no credential field set, Application Default Credentials are used
(`gcloud auth application-default login`, or the service account of the
machine). In the Datalic app the **Google sign-in** option (`auth: gcloud`)
fills `access_token` from this computer's `gcloud` login at every connect.

The Datalic account needs `roles/spanner.databaseReader` (or a fine-grained
role with `SELECT` only) on the database.

## Limitations

- Access policies (column masks, row filters) are not enforced by this driver;
  a governed connection on `spanner` is refused (fail closed).
- Row counts are exact `COUNT(*)` scans; Spanner keeps no cheap statistic.
- No `EXPLAIN`.

## Licence

Apache-2.0
