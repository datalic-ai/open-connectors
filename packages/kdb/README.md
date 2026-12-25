# datalic-kdb

Read-only q select / exec over IPC (PyKX).

**`execute` only reads.** A query that writes is refused before it is sent. Also connect with a user that has read-only
rights: that is the protection that does not depend on this code.

## Use

```python
from datalic_kdb import KdbConnector

db = KdbConnector({...})  # settings below
await db.connect()
print(await db.list_tables())
await db.disconnect()
```

Registered as: `kdb`.

## Connection fields

| Field | Required | Default | Meaning |
|---|---|---|---|
| `host` | yes | `localhost` | q process host |
| `port` | yes | `5000` | q process port (`-p`) |
| `username` / `password` | if `-u`/`-U` is set | — | q IPC credentials |
| `tls` | no | `false` | TLS IPC (q started with `-E 1/2`) |
| `timeout` | no | `30` | Seconds per call |
| `licensed` | no | `false` | Use a licensed PyKX install instead of unlicensed IPC mode |

## Read-only credentials

q has no GRANT system; make the process itself refuse writes from Datalic:

1. Start the q process Datalic connects to with **`-b`** (blocks client write
   access: any IPC message that would modify global state fails with `'noupdate`).
   For an HDB, a read-only gateway process started with `-b` in front of it is best.
2. Require a login with **`-u <passwordfile>`** (or `-U`), and give Datalic its own
   `user:password` line. `-u` also confines file access to the process directory.
3. Optionally define `.z.pg` / `.z.ps` to reject anything that is not a
   `select`/`exec` string as a second server-side layer.

## Query shape (`execute`)

One line of q-sql starting with `select` or `exec`, e.g.
`select t:avg temperature by warehouse from sensors where zone=`cold`. The guard
is an allowlist lexer and refuses, at any depth:

- `\` anywhere (system commands), `;`, `{ }`, `@`, `'`, `!`, `?`, `/`, newlines;
- dotted names (`.z.*`, `.Q.*`, `.h.*`, and `col.minute` casts — use `` `minute$col ``);
- file handles `` `:path `` and `0:` / `1:` / `2:`; `::`; any colon except a
  column name in the select / by phrase;
- q built-ins not on the read allowlist: `system value eval parse reval get set
  hopen hclose hdel read0 read1 save load rsave rload dsave upsert insert update
  delete exit xasc xdesc xkey xcol xcols xgroup getenv setenv hsym show over scan
  peach do if while …`.

The guarded text is then wrapped by the connector to cap rows on the server
(`<n> sublist (<query>)`) and unkey keyed results.

## Licence

Apache-2.0
