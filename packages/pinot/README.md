# datalic-pinot

Read-only Pinot SQL over the broker HTTP API, metadata from the controller REST API.

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_pinot import PinotConnector

db = PinotConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `pinot`.

## Connection fields

| Field | Required | Default | Notes |
|---|---|---|---|
| `broker_host` | yes | `localhost` | Broker (or a load balancer in front of brokers). `host` is an alias. |
| `broker_port` | no | `8099` | `port` is an alias. The batch QuickStart uses `8000`. |
| `controller_host` | no | same as broker | Controller REST API. |
| `controller_port` | no | `9000` | |
| `scheme` | no | `http` | `http` or `https`, used for both endpoints. |
| `user` / `password` | no | — | Basic auth (Pinot `BasicAuthAccessControlFactory`). |
| `token` | no | — | Sent as `Authorization: Bearer <token>` instead of basic auth (e.g. StarTree Cloud). |
| `database` | no | `default` | Pinot database (Pinot 1.2+ multi-database). Acts as the default schema. |
| `verify_ssl` | no | `true` | |
| `timeout_seconds` | no | `60` | Sent as the `timeoutMs` query option. |
| `use_multistage` | no | `false` | Run every query on the multi-stage engine (joins, subqueries). |

## Licence

Apache-2.0
