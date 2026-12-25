# datalic-timestream

Read-only SQL over Timestream for LiveAnalytics.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_timestream import TimestreamConnector

db = TimestreamConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `timestream`.

## Connection fields

| Field | Type | Required | Notes |
|---|---|---|---|
| `region` | string | yes | AWS region of the Timestream databases, e.g. `us-east-1` |
| `database` | string | no | Database to browse; empty lists every database in the region |
| `access_key_id` | string | no | Access key of a read-only IAM user |
| `secret_access_key` | string | no | Its secret key |
| `session_token` | string | no | For temporary credentials |
| `profile` | string | no | A named profile from `~/.aws/credentials` |

With no key and no profile, boto3's usual chain is used (environment
variables, `~/.aws`, an instance or container role). The identity needs
`timestream:Select`, `timestream:DescribeEndpoints`, `timestream:ListDatabases`
/ `ListTables` / `DescribeTable` — the AWS managed policy
`AmazonTimestreamReadOnlyAccess` covers them.

## Limitations

- **No local emulator exists.** The connector is tested with botocore's
  `Stubber`; it has not run against a real account (`liveTested: false`).
  A live run needs an AWS account with Timestream for LiveAnalytics; AWS no
  longer opens LiveAnalytics to new accounts, so it needs an account that
  already uses it.
- Queries are billed by the data they scan; `count_rows` scans the table.
- Access policies (column masks, row filters) are not enforced by this driver;
  a governed connection on `timestream` is refused (fail closed).

## Licence

Apache-2.0
