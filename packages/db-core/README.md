# datalic-db-core

What the Datalic connectors share: the result types, the read-only checks, access policies, and the registry that finds
installed connectors. You rarely install it yourself; each connector brings it along.

## Read-only checks

```python
from datalic_db_core import ReadOnlyQueryError, enforce_read_only_sql

enforce_read_only_sql("SELECT * FROM orders", dialect="postgres")  # fine

try:
    enforce_read_only_sql("WITH x AS (DELETE FROM orders RETURNING *) SELECT * FROM x", dialect="postgres")
except ReadOnlyQueryError as error:
    print(error)
```

The statement is parsed with `sqlglot`. It passes only when it is one statement and nothing in it writes. What cannot be
parsed is refused.

## Finding connectors

```python
from datalic_db_core import ConnectorRegistry

print(ConnectorRegistry.list_available())
connector = ConnectorRegistry.create("sqlite", {"path": "shop.db"})
```

## Adding a connector

Register the class under the `datalic.connectors` entry point:

```toml
[project.entry-points."datalic.connectors"]
mydatabase = "my_package:MyConnector"
```

The methods it needs are in `DatabaseConnector` (`datalic_db_core/interfaces.py`). The other protocols there, such as
`SupportsExplain`, are optional.

## Licence

Apache-2.0
