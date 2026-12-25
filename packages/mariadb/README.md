# Datalic connector for MariaDB

Reads MariaDB. A thin package over `datalic-mysql`: installing it registers the `mariadb` key and exports `MariaDBConnector`.

**`execute` only reads.** Same rules as `datalic-mysql`. Also connect with a database user that has read-only rights: that is the protection that
does not depend on this code.

## Example

```python
import asyncio

from datalic_mariadb import MariaDBConnector

async def main():
    db = MariaDBConnector({
        "host": "127.0.0.1", "port": 23307, "database": "shop", "user": "demo", "password": "demo-only",
    })
    await db.connect()
    try:
        for table in await db.list_tables():
            print(table["fully_qualified"])
        result = await db.execute("SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer ORDER BY total DESC")
        print(result.rows)
        schema = await db.describe_table("orders")
        print([(c.name, c.data_type) for c in schema.columns])
    finally:
        await db.disconnect()

asyncio.run(main())
```

`docker compose up -d` and `python tests/live/seed.py` at the root of this repository start and fill the database that
the example uses.

## Settings

| Setting | Meaning |
|---|---|
| `host`, `port`, `database`, `user`, `password` | Where and how to connect |
| `ssl`, `ssl_ca` | TLS settings |

## Connection config

Standard MySQL-family fields:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | str | `localhost` | Server host |
| `port` | int | `3306` | Server port |
| `user` (or `username`) | str | `root` | Login user |
| `password` | str | `""` | Login password |
| `database` | str | `""` | Database (logical schema) to work in |
| `charset` | str | `utf8mb4` | Connection charset |
| `min_pool_size` | int | `2` | Connection pool minimum |
| `max_pool_size` | int | `10` | Connection pool maximum |

## Example (real, runnable)

`examples/` contains a Docker Compose file, a seeder, and a usage script that
imports from **this** package:

```bash
docker compose -p p7wrap-mariadb -f examples/docker-compose.yml up -d --wait
python examples/seed.py
python examples/basic_usage.py
docker compose -p p7wrap-mariadb -f examples/docker-compose.yml down -v
```

Actual output from a run against `mariadb:11` (port 23306):

```
Seeded shop.orders with 4 rows
---
registry 'mariadb' -> datalic_mysql.connector.MariaDBConnector
version: MariaDB 11.8.6
tables: ['orders']
orders columns: [('id', 'integer'), ('customer', 'string'), ('amount', 'decimal'), ('created_at', 'date')]
{'customer': 'Chen', 'total': Decimal('210.00')}
{'customer': 'Alice', 'total': Decimal('153.75')}
{'customer': 'Bob', 'total': Decimal('75.00')}
```

## Licence

Apache-2.0
