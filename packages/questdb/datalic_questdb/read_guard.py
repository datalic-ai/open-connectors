"""Read-only guard for QuestDB SQL.

QuestDB speaks a SQL dialect with time-series extensions (``SAMPLE BY``,
``LATEST ON ... PARTITION BY``, ``ASOF`` / ``LT`` / ``SPLICE JOIN``,
``FILL(...)``, ``ALIGN TO CALENDAR``, interval literals in
``WHERE ts IN '2024'``). sqlglot cannot parse those, so the shared
AST guard in db-core would refuse every real QuestDB query. This module
is a token-level guard instead, and it fails closed:

1. The text is lexed here — string literals, double-quoted identifiers,
   ``--`` and ``/* */`` comments, numbers, words and punctuation. An
   unterminated string / identifier / comment, an unbalanced bracket or
   any character outside that vocabulary (including non-ASCII letters
   outside literals, which blocks look-alike keyword tricks) is refused.
2. Exactly one statement. A single trailing ``;`` is accepted; anything
   after a ``;`` is refused.
3. The statement starts with ``SELECT``, ``WITH``, ``(`` (a parenthesised
   query), ``EXPLAIN`` (QuestDB's EXPLAIN only plans, it never executes)
   followed by a read, or ``SHOW`` followed by one of
   :data:`SHOW_ALLOWED`.
4. Every bare word that is a QuestDB write / DDL / admin keyword
   (:data:`DENIED_KEYWORDS`) is refused wherever it appears — inside a
   CTE, a subquery or after a set operator. A word right after ``.`` is a
   column reference, not a keyword. Keywords inside string literals,
   comments and quoted identifiers are data.
5. Every function call is checked against :data:`DENIED_FUNCTIONS`
   (sleeps, cache flushes, config reloads, crash simulation, page
   touching, diagnostic dumps).

The guard is one layer; a QuestDB server can also be started with
``http.security.readonly=true`` (see the README), which refuses writes
over HTTP regardless of the text.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_guard import ReadOnlyQueryError

logger = logging.getLogger(__name__)

#: Words a statement may start with.
START_KEYWORDS: frozenset[str] = frozenset({"SELECT", "WITH", "EXPLAIN", "SHOW"})

#: The second word allowed after ``SHOW``.
SHOW_ALLOWED: frozenset[str] = frozenset({
    "TABLES", "COLUMNS", "PARTITIONS", "SERVER_VERSION",
})

#: QuestDB keywords that write, change DDL, administer the server or
#: control a session. Refused anywhere in the statement.
DENIED_KEYWORDS: frozenset[str] = frozenset({
    "INSERT", "UPDATE", "DELETE", "UPSERT", "MERGE", "INTO",
    "CREATE", "ALTER", "DROP", "TRUNCATE", "RENAME", "ATTACH", "DETACH",
    "SQUASH", "DEDUP", "REFRESH",
    "COPY", "BACKUP", "SNAPSHOT", "CHECKPOINT", "VACUUM", "REINDEX",
    "CANCEL", "SUSPEND", "RESUME",
    "GRANT", "REVOKE", "ASSUME", "EXIT",
    "SET", "LOCK", "CALL", "BEGIN", "COMMIT", "ROLLBACK", "DECLARE",
})

#: Functions with side effects or server-level administration.
DENIED_FUNCTIONS: frozenset[str] = frozenset({
    "sleep",
    "touch",
    "simulate_crash",
    "flush_query_cache",
    "reload_config",
    "hydrate_table_metadata",
    "dump_memory_usage",
    "dump_thread_stacks",
    "nextval",  # generic SQL sequence bump; not a QuestDB built-in, refused anyway
    "setval",
})

_MULTI_PUNCT = ("::", "<=", ">=", "<>", "!=", "||", "~*", "!~", "<<", ">>")
_SINGLE_PUNCT = set("(),.;*+-/%=<>!|&~[]:^")
_WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")
_NUMBER_RE = re.compile(r"(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?[A-Za-z]*")


@dataclass(frozen=True)
class Token:
    """One lexical token: ``kind`` is word / qident / string / number / punct."""

    kind: str
    value: str
    pos: int

    @property
    def upper(self) -> str:
        """Upper-cased value, for keyword comparison."""
        return self.value.upper()


def _refuse(reason: str, sql: str) -> ReadOnlyQueryError:
    logger.warning("[questdb read guard] refused: %s | %.200r", reason, sql)
    return ReadOnlyQueryError(f"Read-only QuestDB guard refused the query: {reason}")


def _scan_quoted(text: str, i: int, quote: str, what: str) -> int:
    """Return the index just past a quoted run starting at ``i`` (doubled quote escapes)."""
    j = i + 1
    n = len(text)
    while j < n:
        if text[j] == quote:
            if j + 1 < n and text[j + 1] == quote:
                j += 2
                continue
            return j + 1
        j += 1
    raise _refuse(f"unterminated {what}", text)


def tokenize(text: str) -> list[Token]:
    """Lex QuestDB SQL into tokens; raise ReadOnlyQueryError on anything unknown."""
    tokens: list[Token] = []
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if c in " \t\r\n\f":
            i += 1
            continue
        if text.startswith("--", i):
            j = text.find("\n", i)
            i = n if j < 0 else j + 1
            continue
        if text.startswith("/*", i):
            j = text.find("*/", i + 2)
            if j < 0:
                raise _refuse("unterminated block comment", text)
            i = j + 2
            continue
        if c == "'":
            j = _scan_quoted(text, i, "'", "string literal")
            tokens.append(Token("string", text[i:j], i))
            i = j
            continue
        if c == '"':
            j = _scan_quoted(text, i, '"', "quoted identifier")
            tokens.append(Token("qident", text[i:j], i))
            i = j
            continue
        if c.isdigit() or (c == "." and i + 1 < n and text[i + 1].isdigit()):
            m = _NUMBER_RE.match(text, i)
            assert m is not None
            tokens.append(Token("number", m.group(0), i))
            i = m.end()
            continue
        m = _WORD_RE.match(text, i)
        if m:
            tokens.append(Token("word", m.group(0), i))
            i = m.end()
            continue
        two = text[i:i + 2]
        if two in _MULTI_PUNCT:
            tokens.append(Token("punct", two, i))
            i += 2
            continue
        if c in _SINGLE_PUNCT:
            tokens.append(Token("punct", c, i))
            i += 1
            continue
        raise _refuse(f"unexpected character {c!r} at position {i}", text)
    return tokens


def _check_brackets(tokens: list[Token], sql: str) -> None:
    pairs = {")": "(", "]": "["}
    stack: list[str] = []
    for t in tokens:
        if t.kind != "punct":
            continue
        if t.value in ("(", "["):
            stack.append(t.value)
        elif t.value in pairs:
            if not stack or stack.pop() != pairs[t.value]:
                raise _refuse(f"unbalanced {t.value!r} at position {t.pos}", sql)
    if stack:
        raise _refuse("unbalanced brackets", sql)


def _first_word(tokens: list[Token]) -> Token | None:
    for t in tokens:
        if t.kind == "punct" and t.value == "(":
            continue
        return t
    return None


def enforce_read_only_questdb(query: Any) -> str:
    """Return the statement (trailing ``;`` stripped) if it is a single read; else raise."""
    if not isinstance(query, str):
        raise _refuse(f"expected a SQL string, got {type(query).__name__}", repr(query))
    tokens = tokenize(query)
    if not tokens:
        raise _refuse("empty statement", query)

    # Exactly one statement: a ';' is only allowed as the very last token.
    for idx, t in enumerate(tokens):
        if t.kind == "punct" and t.value == ";" and idx != len(tokens) - 1:
            raise _refuse("more than one statement", query)
    body = tokens[:-1] if tokens[-1].value == ";" and tokens[-1].kind == "punct" else tokens
    if not body:
        raise _refuse("empty statement", query)
    _check_brackets(body, query)

    first = _first_word(body)
    if first is None or first.kind != "word" or first.upper not in START_KEYWORDS:
        shown = first.value if first is not None else "("
        raise _refuse(f"statement must start with SELECT, WITH, EXPLAIN or SHOW, not {shown!r}", query)
    if first.upper in ("SHOW",) and body[0] is not first:
        raise _refuse("SHOW cannot be parenthesised", query)
    if first.upper == "SHOW":
        nxt = body[1] if len(body) > 1 else None
        if nxt is None or nxt.kind != "word" or nxt.upper not in SHOW_ALLOWED:
            raise _refuse("only SHOW TABLES / COLUMNS / PARTITIONS / SERVER_VERSION are allowed", query)
    if first.upper == "EXPLAIN":
        rest = _first_word(body[body.index(first) + 1:])
        if rest is None or rest.kind != "word" or rest.upper not in ("SELECT", "WITH"):
            raise _refuse("EXPLAIN must be followed by a SELECT or WITH query", query)

    for idx, t in enumerate(body):
        if t.kind != "word":
            continue
        prev = body[idx - 1] if idx > 0 else None
        if prev is not None and prev.kind == "punct" and prev.value == ".":
            continue  # column / table reference after a qualifier
        nxt = body[idx + 1] if idx + 1 < len(body) else None
        if t.upper in DENIED_KEYWORDS:
            raise _refuse(f"keyword {t.upper} is not allowed on a read-only connection", query)
        if nxt is not None and nxt.kind == "punct" and nxt.value == "(":
            if t.value.lower() in DENIED_FUNCTIONS:
                raise _refuse(f"function {t.value.lower()}() is not allowed", query)
    text = query.strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    return text


def is_read_only_questdb(query: Any) -> bool:
    """Boolean form of :func:`enforce_read_only_questdb`."""
    try:
        enforce_read_only_questdb(query)
    except ReadOnlyQueryError:
        return False
    return True


def statement_kind(query: str) -> str:
    """Return the leading keyword of an already-guarded statement (SELECT/WITH/EXPLAIN/SHOW)."""
    first = _first_word(tokenize(query))
    if first is None or first.kind != "word":
        raise ValueError(f"unknown statement kind for {query!r}")
    return first.upper


__all__ = [
    "DENIED_FUNCTIONS",
    "DENIED_KEYWORDS",
    "SHOW_ALLOWED",
    "START_KEYWORDS",
    "Token",
    "enforce_read_only_questdb",
    "is_read_only_questdb",
    "statement_kind",
    "tokenize",
]
