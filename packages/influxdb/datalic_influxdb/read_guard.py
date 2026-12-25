"""InfluxDB read-only guard for Flux and InfluxQL.

Flux is a functional language: a write is not a statement keyword but a
function call anywhere in the pipeline — ``|> to(bucket: "x")`` after a
perfectly ordinary ``from() |> range()``, ``experimental.to(...)`` inside a
helper function, ``sql.to(...)`` to a foreign database, ``http.post(...)``
to any URL. The old guard looked at the first word of the query, so
``from(bucket: "a") |> range(start: -1h) |> to(bucket: "b")`` passed as a
read.

This guard works on tokens, not on the first word:

1. Comments and string literals are blanked out first, so a write function
   named inside a string (``r.msg == "to(x)"``) does not trip it, and a real
   call cannot hide in a comment.
2. Every ``import "<package>"`` is checked against the side-effecting
   packages (``http``, ``sql``, ``socket``, ``mqtt``, ``slack``, the
   ``contrib/*`` notification packages, secrets, …). Importing one is
   refused outright, so aliasing (``import h "http"``) cannot get past the
   call check.
3. Every identifier is checked at any depth: the universe sink ``to`` (and
   ``wideTo``) used as a call or as a value (``f = to``) is refused; a named
   argument spelled ``to:`` (``date.add(d: 1h, to: now())``) and a record
   field access (``r.to``) are not calls and stay allowed.
4. Qualified calls (``experimental.to``, ``influxdb.wideTo``, ``sql.to``,
   ``http.post``, ``requests.post``, ``testing.load`` …) are refused.

InfluxQL (v1) gets a statement check: any write / DDL / admin statement
anywhere in a ``;``-separated batch, and ``SELECT … INTO`` (which writes the
result into another measurement), are refused.
"""

from __future__ import annotations

import logging
import re

logger = logging.getLogger(__name__)


class FluxReadOnlyError(ValueError):
    """A Flux / InfluxQL query is not provably read-only."""


#: Flux packages whose functions write, send data off the server, or read
#: secrets. Importing any of them is refused. A trailing ``/`` refuses every
#: package under that path.
DENIED_IMPORTS: frozenset[str] = frozenset({
    "http", "experimental/http", "http/requests", "experimental/http/requests",
    "sql", "socket", "mqtt", "experimental/mqtt", "kafka",
    "slack", "pagerduty", "opsgenie", "telegram", "teams", "discord",
    "servicenow", "bigpanda", "sensu", "victorops", "zenoss", "alerta",
    "pushbullet", "webexteams", "influxdata/influxdb/secrets",
    "influxdata/influxdb/monitor", "influxdata/influxdb/tasks",
    "experimental/csv", "experimental/prometheus", "experimental/bigtable",
    "experimental/iox", "experimental/notification", "testing",
    "contrib/",
    # ``universe`` is implicit; importing it by name only serves to alias
    # its sink (``import u "universe"`` then ``u.to``).
    "universe",
    # ``csv.from(url:)`` and ``sample.data`` fetch from outside the server.
    "csv", "influxdata/influxdb/sample",
})

#: Bare identifiers refused wherever they appear as a value or a call.
DENIED_IDENTIFIERS: frozenset[str] = frozenset({"to", "wideTo"})

#: Qualified functions refused anywhere (lower-cased ``pkg.fn``). A trailing
#: ``.`` refuses every function of that package (catches aliased imports
#: that slipped through, and packages we never want called).
DENIED_QUALIFIED: frozenset[str] = frozenset({
    "experimental.to", "experimental.wideto", "influxdb.to", "influxdb.wideto",
    "universe.to", "universe.wideto",
    "sql.to", "kafka.to", "mqtt.to", "mqtt.publish",
    "http.post", "http.endpoint", "requests.", "socket.", "secrets.",
    "slack.", "pagerduty.", "opsgenie.", "telegram.", "teams.", "discord.",
    "servicenow.", "bigpanda.", "sensu.", "victorops.", "zenoss.", "alerta.",
    "pushbullet.", "webexteams.", "monitor.", "tasks.", "testing.",
})

_IMPORT_RE = re.compile(r'\bimport\s+(?:[A-Za-z_]\w*\s+)?"([^"]*)"')
_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

_INFLUXQL_DENIED_RE = re.compile(
    r"(?:^|;)\s*(?:"
    r"INSERT\b|DELETE\b|DROP\b|CREATE\b|ALTER\b|GRANT\b|REVOKE\b|"
    r"KILL\b|SET\s+PASSWORD\b"
    r")",
    re.IGNORECASE,
)
_INFLUXQL_SELECT_INTO_RE = re.compile(r"\bSELECT\b[^;]*?\bINTO\b", re.IGNORECASE | re.DOTALL)
_LOOKS_INFLUXQL_RE = re.compile(r"^\s*(SELECT|SHOW|INSERT|DELETE|DROP|CREATE|ALTER|GRANT|REVOKE|KILL|SET)\b",
                                re.IGNORECASE)


def _refuse(reason: str, query: str) -> FluxReadOnlyError:
    preview = " ".join(query.split())[:120]
    logger.warning("[influx_read_guard] refused: %s | query=%r", reason, preview)
    return FluxReadOnlyError(f"Read-only mode: {reason}. Query: {preview}")


def _blank_strings_and_comments(text: str) -> tuple[str, list[str]]:
    """Return ``text`` with comments removed and string bodies blanked.

    Also returns the raw string-literal bodies (``import`` paths are read
    from them). Flux strings are double-quoted with backslash escapes and may
    span lines; comments run from ``//`` to the end of the line.
    """
    out: list[str] = []
    strings: list[str] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            while i < n and text[i] != "\n":
                i += 1
            continue
        if ch == '"':
            j = i + 1
            body: list[str] = []
            while j < n and text[j] != '"':
                if text[j] == "\\" and j + 1 < n:
                    body.append(text[j:j + 2])
                    j += 2
                    continue
                body.append(text[j])
                j += 1
            if j >= n:
                raise _refuse("a string literal is not closed", text)
            strings.append("".join(body))
            out.append('""')
            i = j + 1
            continue
        out.append(ch)
        i += 1
    return "".join(out), strings


def _denied_qualified(name: str) -> bool:
    lowered = name.lower()
    for entry in DENIED_QUALIFIED:
        if entry.endswith("."):
            if lowered.startswith(entry):
                return True
        elif lowered == entry:
            return True
    return False


def _import_denied(path: str) -> bool:
    for entry in DENIED_IMPORTS:
        if entry.endswith("/"):
            if path.startswith(entry):
                return True
        elif path == entry:
            return True
    return False


def enforce_read_only_flux(query: str) -> None:
    """Refuse ``query`` unless it is a read-only Flux script.

    Raises :class:`FluxReadOnlyError` (a ``ValueError``) with the reason.
    """
    if not isinstance(query, str):
        raise FluxReadOnlyError(
            f"Read-only mode: a Flux query must be a string, got {type(query).__name__}"
        )
    code, _ = _blank_strings_and_comments(query)

    # Imports are read from the original text (the path is a string literal).
    for match in _IMPORT_RE.finditer(_strip_comments_only(query)):
        path = match.group(1).strip()
        if _import_denied(path):
            raise _refuse(f'importing "{path}" is not allowed (it writes or sends data)', query)

    # Identifiers with their qualifier and what follows them.
    for match in _IDENT_RE.finditer(code):
        name = match.group(0)
        start, end = match.span()
        before = code[:start].rstrip()
        after = code[end:].lstrip()
        if before.endswith("."):
            # A member: ``pkg.fn`` (qualified call) or ``r.field`` (record field).
            qual = re.search(r"([A-Za-z_]\w*)\s*\.\s*$", before)
            qualified = f"{qual.group(1)}.{name}" if qual else name
            if _denied_qualified(qualified):
                raise _refuse(f"{qualified}() writes or sends data and is not allowed", query)
            continue
        if name in DENIED_IDENTIFIERS:
            if after.startswith(":") and not after.startswith(":="):
                continue  # a named argument / record key spelled ``to:``
            raise _refuse(f"{name}() writes to a bucket and is not allowed", query)


def _strip_comments_only(text: str) -> str:
    out: list[str] = []
    in_str = False
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if in_str:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(text[i + 1])
                i += 2
                continue
            if ch == '"':
                in_str = False
            i += 1
            continue
        if ch == '"':
            in_str = True
            out.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            while i < n and text[i] != "\n":
                i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def enforce_read_only_influxql(query: str) -> None:
    """Refuse an InfluxQL batch unless every statement reads.

    Raises :class:`FluxReadOnlyError` (a ``ValueError``) with the reason.
    """
    if _INFLUXQL_DENIED_RE.search(query):
        raise _refuse("InfluxQL write / DDL / admin statements are not allowed", query)
    if _INFLUXQL_SELECT_INTO_RE.search(query):
        raise _refuse("SELECT ... INTO writes into another measurement and is not allowed", query)


def enforce_read_only_influx(query: str) -> None:
    """Refuse ``query`` unless it is a read-only Flux script or InfluxQL batch.

    InfluxQL is recognised by its leading statement keyword; everything else
    is checked as Flux. Both checks run on InfluxQL-looking text, so a Flux
    script cannot dodge the Flux check by starting with ``SELECT``.
    """
    if not isinstance(query, str):
        raise FluxReadOnlyError(
            f"Read-only mode: an InfluxDB query must be a string, got {type(query).__name__}"
        )
    if _LOOKS_INFLUXQL_RE.match(query):
        enforce_read_only_influxql(query)
    enforce_read_only_flux(query)


__all__ = [
    "DENIED_IDENTIFIERS",
    "DENIED_IMPORTS",
    "DENIED_QUALIFIED",
    "FluxReadOnlyError",
    "enforce_read_only_flux",
    "enforce_read_only_influx",
    "enforce_read_only_influxql",
]
