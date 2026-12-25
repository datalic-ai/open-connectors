"""Read-only guard for ksqlDB statements.

ksqlDB runs whatever statement it receives, and most of its statement set
changes the cluster: ``CREATE STREAM/TABLE [AS SELECT]`` starts persistent
queries and creates topics, ``INSERT INTO`` writes records, ``DROP ... DELETE
TOPIC`` deletes data, ``TERMINATE`` / ``PAUSE`` / ``RESUME`` stop queries,
``SET`` / ``DEFINE`` change the session, ``RUN SCRIPT`` runs a file.

So this guard is an allowlist. A statement is accepted only when:

1. It is ONE statement: a ``;`` may only end it (outside string literals and
   quoted identifiers), and comments are stripped before anything is judged.
2. Its first keyword is ``SELECT``, ``SHOW``, ``LIST``, ``DESCRIBE`` or
   ``EXPLAIN``; an ``EXPLAIN`` must explain a ``SELECT`` or a query id (never
   ``EXPLAIN CREATE ... AS SELECT``).
3. No refused keyword appears anywhere outside literals (``INSERT``,
   ``CREATE``, ``DROP``, ``TERMINATE``, ... — a SELECT has no place for them).
4. ``SHOW`` / ``LIST`` name only the read-only listings
   (STREAMS, TABLES, TOPICS, QUERIES, PROPERTIES, TYPES, FUNCTIONS, CONNECTORS,
   VARIABLES); ``SHOW ... EXTENDED`` is fine.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

MAX_STATEMENT_CHARS = 20000

READ_VERBS = frozenset({"SELECT", "SHOW", "LIST", "DESCRIBE", "EXPLAIN"})

#: Keywords that only appear in statements that change something.
REFUSED_KEYWORDS = frozenset({
    "INSERT", "CREATE", "DROP", "TERMINATE", "ALTER", "PAUSE", "RESUME", "SET", "UNSET", "DEFINE",
    "UNDEFINE", "RUN", "SCRIPT", "ASSERT", "PRINT", "DELETE", "UPDATE", "REPLACE", "TRUNCATE",
})

#: What SHOW / LIST may list.
LISTINGS = frozenset({"STREAMS", "TABLES", "TOPICS", "QUERIES", "PROPERTIES", "TYPES", "FUNCTIONS",
                      "CONNECTORS", "VARIABLES", "ALL"})

_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_QUERY_ID = re.compile(r"^[A-Za-z0-9_]+$")


class KsqlQueryRefused(ValueError):
    """The text is not one provably read-only ksqlDB statement."""


@dataclass(frozen=True)
class KsqlStatement:
    """An accepted statement: its text (with one trailing ``;``), verb and kind."""

    text: str
    verb: str
    #: ``pull`` / ``push`` for a SELECT, else ``admin`` (a SHOW / LIST / DESCRIBE / EXPLAIN).
    kind: str
    has_limit: bool = False


def _scan(text: str) -> tuple[list[str], str]:
    """Upper-cased bare words outside literals, and the text with comments removed.

    Raises on an unterminated literal or comment, or a ``;`` before the end.
    """
    words: list[str] = []
    out: list[str] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch == "-" and text.startswith("--", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
            continue
        if ch == "/" and text.startswith("/*", i):
            j = text.find("*/", i + 2)
            if j < 0:
                raise KsqlQueryRefused("unterminated comment")
            i = j + 2
            out.append(" ")
            continue
        if ch in ("'", "`", '"'):
            j = i + 1
            while True:
                if j >= n:
                    raise KsqlQueryRefused("unterminated quoted text")
                if text[j] == ch:
                    if ch == "'" and j + 1 < n and text[j + 1] == "'":  # '' escapes a quote
                        j += 2
                        continue
                    break
                j += 1
            out.append(text[i:j + 1])
            i = j + 1
            continue
        if ch == ";":
            if text[i + 1:].strip():
                raise KsqlQueryRefused("run one statement at a time")
            i += 1
            continue
        m = _WORD.match(text, i)
        if m:
            words.append(m.group(0).upper())
            out.append(m.group(0))
            i = m.end()
            continue
        out.append(ch)
        i += 1
    return words, "".join(out).strip()


def assert_read_only(query: object) -> KsqlStatement:
    """Return the accepted statement, or raise :class:`KsqlQueryRefused` saying why."""
    if not isinstance(query, str):
        raise KsqlQueryRefused(f"a ksqlDB statement must be text, got {type(query).__name__}")
    if not query.strip():
        raise KsqlQueryRefused("the statement is empty")
    if len(query) > MAX_STATEMENT_CHARS:
        raise KsqlQueryRefused(f"the statement is longer than {MAX_STATEMENT_CHARS} characters")
    words, clean = _scan(query)
    if not words:
        raise KsqlQueryRefused("no statement found")
    verb = words[0]
    if verb not in READ_VERBS:
        raise KsqlQueryRefused(
            f"Read-only mode: {verb} is not allowed; only SELECT, SHOW, LIST, DESCRIBE and EXPLAIN run")
    bad = sorted(set(words) & REFUSED_KEYWORDS)
    if bad:
        raise KsqlQueryRefused(f"Read-only mode: {', '.join(bad)} is not allowed in a read")
    if verb in ("SHOW", "LIST"):
        if len(words) < 2 or words[1] not in LISTINGS:
            raise KsqlQueryRefused(f"{verb} must name one of {', '.join(sorted(LISTINGS))}")
    if verb == "EXPLAIN":
        rest = clean.split(None, 1)[1].strip().rstrip(";").strip() if len(clean.split(None, 1)) > 1 else ""
        if not rest or not (words[1] == "SELECT" or _QUERY_ID.match(rest)):
            raise KsqlQueryRefused("EXPLAIN must explain a SELECT or a query id")
    kind = "admin"
    if verb == "SELECT":
        kind = "push" if _emits_changes(words) else "pull"
    return KsqlStatement(text=clean.rstrip(";").rstrip() + ";", verb=verb, kind=kind, has_limit="LIMIT" in words)


def _emits_changes(words: list[str]) -> bool:
    return any(a == "EMIT" and b in ("CHANGES", "FINAL") for a, b in zip(words, words[1:]))


def check_name(name: str, what: str = "name") -> str:
    """Return ``name`` when it is a plain ksqlDB identifier, else raise."""
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,254}", name):
        raise KsqlQueryRefused(f"invalid {what}: {name!r}")
    return name


__all__ = ["KsqlQueryRefused", "KsqlStatement", "LISTINGS", "READ_VERBS", "REFUSED_KEYWORDS",
           "assert_read_only", "check_name"]
