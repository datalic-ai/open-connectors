# datalic-objectstore

Read-only DuckDB SQL over files in S3 / S3-compatible (MinIO, R2), Google Cloud Storage and Azure Blob.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_objectstore import ObjectStoreConnector

db = ObjectStoreConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `objectstore`, `s3`, `gcs`, `azureblob`.

## Settings

The settings the code reads: `access_key_id`, `account_name`, `anonymous`, `bucket`, `connection_string`, `container`, `endpoint`, `extension_directory`, `max_files`, `memory_limit`, `name`, `prefix`, `project`, `provider`, `region`, `roots`, `sas_token`, `secret_access_key`, `service_account_file`, `service_account_info`, `session_token`, `threads`, `token`, `url_style`, `use_ssl`.

## Licence

Apache-2.0
