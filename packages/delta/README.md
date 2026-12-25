# datalic-delta

Read-only DuckDB SQL over Delta tables (local, S3, GCS, Azure) with deltalake (delta-rs) metadata.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_delta import DeltaConnector

db = DeltaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `delta`.

## Example and settings

```python
from datalic_delta import DeltaConnector

conn = DeltaConnector({
    "root": "s3://lake/delta/",                       # discover every table under it
    "tables": {"sales": "s3://lake/other/sales"},     # and/or name them
    "storage": {"access_key_id": "...", "secret_access_key": "...", "region": "eu-west-1"},
})
await conn.list_versions("orders")       # version, time, operation
await conn.read_version("orders", 0)     # time travel
await conn.get_partition_columns("orders")
await conn.list_table_files("orders")    # path, size, records, partition values
```

`storage` uses the `datalic-objectstore` provider format and is translated
to delta-rs `storage_options` for metadata reads and to DuckDB secrets for
scans. Row counts / sizes come from the log's add actions — no scan.

## Licence

Apache-2.0
