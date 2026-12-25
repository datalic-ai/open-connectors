# datalic-athena

Amazon Athena connector on the native AWS API (start/poll/fetch), Presto/Trino SQL dialect.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_athena import AthenaConnector

db = AthenaConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `athena`.

## Changing data

These run only when you call or set them. They do not ask first:

- `kill_query` stops a running query or session.

## Connection config

| Key | Type | Default | Meaning |
|---|---|---|---|
| `region` | str | `us-east-1` | AWS region of the workgroup/catalog |
| `workgroup` | str | `primary` | Athena workgroup queries run in |
| `output_location` | str | `None` | S3 staging URI for results (`s3://bucket/prefix/`). Required unless the workgroup enforces one |
| `database` | str | `default` | Glue database queries are scoped to |
| `catalog` | str | `AwsDataCatalog` | Data catalog in the query-execution context |
| `access_key` / `aws_access_key_id` | str | `None` | Explicit credentials; omit to use the ambient AWS chain (env vars, `~/.aws`, instance role) |
| `secret_key` / `aws_secret_access_key` | str | `None` | Paired with the access key |
| `session_token` / `aws_session_token` | str | `None` | For temporary credentials |
| `endpoint_url` | str | `None` | Override endpoint (testing) |
| `poll_interval_seconds` | float | `0.5` | Initial GetQueryExecution poll interval (backs off toward 2s) |

## Query shapes `execute()` accepts

SQL strings only (Presto/Trino dialect). A dict or list raises `ValueError`.

```sql
SELECT region, count(*) AS orders, sum(total) AS revenue
FROM "datalic_athena_example"."orders"
GROUP BY region
ORDER BY revenue DESC
```

- `max_rows` caps returned rows (`truncated=True` when more exist).
- `timeout_seconds` stops the query server-side (`StopQueryExecution`) and
  raises `TimeoutError` — an abandoned query never keeps scanning/billing.
- `order_by` / `order_dir` / `offset` wrap the query in Trino's
  `ORDER BY ... OFFSET m LIMIT n` tail for grid sort/paging.
- A `FAILED` execution raises with Athena's `StateChangeReason` verbatim.

## Examples (real AWS — no mocks)

Athena is cloud-only; the examples talk to the real service using your AWS
credentials (env vars, `~/.aws`, or an instance role). Costs are
negligible: a few KB in S3 and a handful of tiny queries.

```bash
# 1. Seed: creates the bucket, uploads a small CSV, creates the Glue
#    database datalic_athena_example and the external orders table.
ATHENA_EXAMPLE_BUCKET=<a-bucket-name-your-account-can-create> \
ATHENA_REGION=eu-west-1 \
python examples/seed.py

# 2. Connect, list, describe, query through the connector.
ATHENA_DATABASE=datalic_athena_example \
ATHENA_OUTPUT_LOCATION=s3://<bucket>/athena-results/ \
ATHENA_REGION=eu-west-1 \
python examples/basic_usage.py
```

Without credentials both scripts exit with a clear message — they never
mock the service.

### Example output

Captured from a real run against AWS Athena (eu-west-1, engine v3):

```text
engine  : Athena engine version 3
tables  : ['"datalic_athena_example"."orders"']
columns : [('order_id', 'integer'), ('region', 'string'), ('total', 'float'), ('order_date', 'string')]
query   : 3 rows in 727ms
          {'region': 'amer', 'orders': 3, 'revenue': 427.85}
          {'region': 'emea', 'orders': 3, 'revenue': 402.5}
          {'region': 'apac', 'orders': 2, 'revenue': 145.24}
refused : CTAS blocked as expected — This connection is read-only. Switch the connection to read-write in Settings → Connections to enable this operation.
```

## Licence

Apache-2.0
