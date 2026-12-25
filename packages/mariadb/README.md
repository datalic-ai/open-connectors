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

## Licence

Apache-2.0
