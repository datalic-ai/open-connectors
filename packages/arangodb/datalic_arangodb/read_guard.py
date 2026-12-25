"""Strict read-only guard for AQL (ArangoDB Query Language).

AQL has no statement separator and no DDL — every write is one of five
data-modification operations (``INSERT``, ``UPDATE``, ``REPLACE``,
``REMOVE``, ``UPSERT``), and they may appear inside a subquery
(``LET x = (FOR d IN c REMOVE d IN c)``). A keyword regex over the raw
text cannot tell a write keyword from the same word inside a string
literal or used as an attribute name, so this module lexes the query
first and decides on tokens:

1. The text must lex cleanly: unterminated strings / comments / quoted
   names and unbalanced brackets are refused.
2. The first keyword must start a read (``FOR``, ``LET``, ``RETURN``,
   ``WITH``).
3. ``;`` is refused (AQL has no multi-statement form, so its presence
   means the text is not AQL we understand).
4. Every bare word that is an AQL keyword must be on the read
   allowlist; the five data-modification keywords are refused at any
   depth. Words after ``.`` are attribute names; backticked names are
   identifiers.
5. Calls to user-defined functions (``NS::FN()``) are refused — they run
   JavaScript on the server. A small set of built-ins with side effects
   or dynamic dispatch (``SLEEP``, ``CALL``, ``APPLY``, ``V8``) is refused.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_guard import ReadOnlyQueryError

logger = logging.getLogger(__name__)

#: Keywords that may begin a read query.
START_KEYWORDS: frozenset[str] = frozenset({"FOR", "LET", "RETURN", "WITH"})

#: Data-modification keywords — refused anywhere in the query.
WRITE_KEYWORDS: frozenset[str] = frozenset({
    "INSERT", "UPDATE", "REPLACE", "REMOVE", "UPSERT",
})

#: AQL keywords a read query may use.
READ_KEYWORDS: frozenset[str] = frozenset({
    "FOR", "RETURN", "FILTER", "SEARCH", "SORT", "LIMIT", "LET", "COLLECT",
    "WINDOW", "WITH", "AGGREGATE", "ALL", "ALL_SHORTEST_PATHS", "AND", "ANY",
    "ASC", "DESC", "DISTINCT", "FALSE", "IN", "INBOUND", "INTO", "K_PATHS",
    "K_SHORTEST_PATHS", "LIKE", "NONE", "NOT", "NULL", "OR", "OUTBOUND",
    "SHORTEST_PATH", "TRUE", "AT", "LEAST",
})

#: Every reserved AQL keyword (read + write). A bare word in this set but
#: not in :data:`READ_KEYWORDS` is refused.
RESERVED_KEYWORDS: frozenset[str] = READ_KEYWORDS | WRITE_KEYWORDS

#: Built-in functions refused on a read-only connection.
DENIED_FUNCTIONS: frozenset[str] = frozenset({"SLEEP", "CALL", "APPLY", "V8"})

#: Top-level clause keywords that may not appear inside a filter
#: expression supplied separately (``analyze_column``'s where_clause).
CLAUSE_KEYWORDS: frozenset[str] = frozenset({
    "FOR", "RETURN", "FILTER", "SEARCH", "SORT", "LIMIT", "LET", "COLLECT",
    "WINDOW", "WITH", "PRUNE", "OPTIONS",
}) | WRITE_KEYWORDS

_WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_NUM_RE = re.compile(
    r"(?:0[xX][0-9A-Fa-f]+|0[bB][01]+|\d+(?:\.\d*)?(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?)"
)
_BIND_RE = re.compile(r"@@?[A-Za-z0-9_]+")
_PUNCT = ("::", "==", "!=", "<=", ">=", "=~", "!~", "&&", "||", "..", "**",
          "(", ")", "[", "]", "{", "}", ",", ".", ":", "?", "+", "-", "*",
          "/", "%", "<", ">", "=", "!")
_OPEN = {"(": ")", "[": "]", "{": "}"}
_CLOSE = {")", "]", "}"}


@dataclass(frozen=True)
class Token:
    """One lexed AQL token."""

    kind: str  # word | qname | string | number | bind | punct
    text: str
    pos: int


def _refuse(reason: str) -> ReadOnlyQueryError:
    logger.warning("[aql read guard] refused: %s", reason)
    return ReadOnlyQueryError(f"Read-only AQL guard refused the query: {reason}")


def tokenize(text: str) -> list[Token]:
    """Lex AQL text into tokens; comments are dropped. Raises on bad input."""
    tokens: list[Token] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
            continue
        if text.startswith("//", i):
            end = text.find("\n", i)
            i = n if end < 0 else end + 1
            continue
        if text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end < 0:
                raise _refuse("unterminated block comment")
            i = end + 2
            continue
        if ch in ("'", '"'):
            j = i + 1
            while j < n and text[j] != ch:
                j += 2 if text[j] == "\\" else 1
            if j >= n:
                raise _refuse("unterminated string literal")
            tokens.append(Token("string", text[i:j + 1], i))
            i = j + 1
            continue
        if ch in ("`", "´"):
            end = text.find(ch, i + 1)
            if end < 0:
                raise _refuse("unterminated quoted name")
            tokens.append(Token("qname", text[i + 1:end], i))
            i = end + 1
            continue
        if ch == "@":
            m = _BIND_RE.match(text, i)
            if not m:
                raise _refuse(f"malformed bind parameter at offset {i}")
            tokens.append(Token("bind", m.group(0), i))
            i = m.end()
            continue
        m = _NUM_RE.match(text, i)
        if m and (ch.isdigit() or (ch == "." and i + 1 < n and text[i + 1].isdigit())):
            tokens.append(Token("number", m.group(0), i))
            i = m.end()
            continue
        m = _WORD_RE.match(text, i)
        if m:
            tokens.append(Token("word", m.group(0), i))
            i = m.end()
            continue
        if ch == ";":
            raise _refuse("';' is not part of AQL — only one query may be sent")
        for p in _PUNCT:
            if text.startswith(p, i):
                tokens.append(Token("punct", p, i))
                i += len(p)
                break
        else:
            raise _refuse(f"unexpected character {ch!r} at offset {i}")
    return tokens


def _check_brackets(tokens: list[Token]) -> None:
    stack: list[str] = []
    for t in tokens:
        if t.kind != "punct":
            continue
        if t.text in _OPEN:
            stack.append(_OPEN[t.text])
        elif t.text in _CLOSE:
            if not stack or stack.pop() != t.text:
                raise _refuse(f"unbalanced bracket {t.text!r} at offset {t.pos}")
    if stack:
        raise _refuse("unbalanced brackets")


def _is_attribute(tokens: list[Token], i: int) -> bool:
    """True when the word at ``i`` is an attribute name, not a keyword."""
    prev = tokens[i - 1] if i > 0 else None
    nxt = tokens[i + 1] if i + 1 < len(tokens) else None
    if prev is not None and prev.kind == "punct" and prev.text == ".":
        return True
    # Object-literal key: `{ key: ... }` / `, key: ...`
    if (nxt is not None and nxt.kind == "punct" and nxt.text == ":"
            and prev is not None and prev.kind == "punct" and prev.text in ("{", ",")):
        return True
    return False


def _check_tokens(tokens: list[Token]) -> None:
    for i, t in enumerate(tokens):
        if t.kind == "punct" and t.text == "::":
            raise _refuse("user-defined function calls (NS::FN) are not allowed")
        if t.kind != "word" or _is_attribute(tokens, i):
            continue
        upper = t.text.upper()
        nxt = tokens[i + 1] if i + 1 < len(tokens) else None
        is_call = nxt is not None and nxt.kind == "punct" and nxt.text == "("
        if upper in WRITE_KEYWORDS:
            raise _refuse(f"write operation {upper} is not allowed")
        if is_call and upper in DENIED_FUNCTIONS:
            raise _refuse(f"function {upper}() is not allowed")
        if upper in RESERVED_KEYWORDS and upper not in READ_KEYWORDS:
            raise _refuse(f"keyword {upper} is not allowed")


def enforce_read_only_aql(query: Any) -> str:
    """Return the stripped AQL text when it is a single read; raise otherwise."""
    if not isinstance(query, str):
        raise _refuse(f"AQL must be a string, got {type(query).__name__}")
    text = query.strip()
    if not text:
        raise _refuse("empty query")
    tokens = tokenize(text)
    if not tokens:
        raise _refuse("query has no tokens")
    _check_brackets(tokens)
    first = tokens[0]
    if first.kind != "word" or first.text.upper() not in START_KEYWORDS:
        raise _refuse(
            f"a read query must start with one of {sorted(START_KEYWORDS)}, "
            f"not {first.text!r}"
        )
    _check_tokens(tokens)
    return text


def is_read_only_aql(query: Any) -> bool:
    """Boolean form of :func:`enforce_read_only_aql`."""
    try:
        enforce_read_only_aql(query)
    except ReadOnlyQueryError:
        return False
    return True


def enforce_filter_expression(expr: Any) -> str:
    """Validate a standalone AQL boolean expression (no clauses, balanced)."""
    if not isinstance(expr, str) or not expr.strip():
        raise _refuse("filter expression must be a non-empty string")
    tokens = tokenize(expr)
    _check_brackets(tokens)
    _check_tokens(tokens)
    for i, t in enumerate(tokens):
        if (t.kind == "word" and not _is_attribute(tokens, i)
                and t.text.upper() in CLAUSE_KEYWORDS):
            raise _refuse(f"filter expression may not contain the clause {t.text.upper()}")
    return expr.strip()


def split_with_prefix(query: str) -> tuple[str, str]:
    """Split a leading ``WITH c1, c2`` collection declaration from the body.

    AQL requires ``WITH`` at the very top of a query, so a query that is
    wrapped in a subquery for paging/counting keeps its ``WITH`` outside.
    Returns ``("", query)`` when there is no such prefix.
    """
    tokens = tokenize(query)
    if not tokens or tokens[0].kind != "word" or tokens[0].text.upper() != "WITH":
        return "", query
    i = 1
    while i < len(tokens):
        t = tokens[i]
        if t.kind in ("word", "qname", "bind") and (
            t.kind != "word" or t.text.upper() not in START_KEYWORDS
        ):
            i += 1
            if i < len(tokens) and tokens[i].kind == "punct" and tokens[i].text == ",":
                i += 1
                continue
            break
        break
    if i >= len(tokens):
        return "", query
    cut = tokens[i].pos
    return query[:cut].strip(), query[cut:].strip()


__all__ = [
    "CLAUSE_KEYWORDS",
    "DENIED_FUNCTIONS",
    "READ_KEYWORDS",
    "RESERVED_KEYWORDS",
    "START_KEYWORDS",
    "WRITE_KEYWORDS",
    "Token",
    "enforce_filter_expression",
    "enforce_read_only_aql",
    "is_read_only_aql",
    "split_with_prefix",
    "tokenize",
]
