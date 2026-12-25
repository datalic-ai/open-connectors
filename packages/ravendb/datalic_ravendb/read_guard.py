"""Strict read-only guard for RavenDB Query Language (RQL).

RQL is RavenDB's one query language, and the same text endpoint that runs a
read can, with an ``update { ... }`` clause, patch every matched document.
JavaScript appears in RQL in three places — ``declare function`` blocks,
``select { ... }`` object-literal projections and ``update { ... }`` patch
bodies — and none of them is something this connector can vouch for.

The guard lexes the text (string literals, quoted identifiers, ``//`` and
``/* */`` comments, numbers, ``$parameters``) and decides on tokens, so a
write keyword inside a string, a comment or a property path is data:

1. The text must lex. An unterminated string or comment, an unbalanced
   parenthesis or bracket, or any character outside RQL's token set
   (a full-width semicolon, say) is refused.
2. Exactly one statement: a ``;`` is accepted only as the final token.
3. The statement starts with ``from`` (``from <collection>``,
   ``from index '<name>'``, ``from @all_docs``).
4. Braces are refused anywhere — they only open JavaScript (object-literal
   projections, ``update`` bodies, function bodies).
5. Every bare word that is an RQL keyword must be on the read-keyword
   allowlist; ``update``, ``declare``, ``function``, ``match`` and ``with``
   are RQL keywords that are not, so they are refused wherever they appear.
6. Calls to JavaScript patch helpers (``put``, ``del``, ``patch``,
   ``incrementCounter``, ``deleteCounter``, …) are refused.

Words after a ``.`` are property paths and quoted text is a literal or a
quoted identifier, so neither is read as a keyword.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any

from datalic_db_core.read_guard import ReadOnlyQueryError

logger = logging.getLogger(__name__)

#: RQL keywords a read may use.
READ_KEYWORDS: frozenset[str] = frozenset({
    "from", "index", "where", "and", "or", "not", "between", "in", "all",
    "select", "load", "include", "group", "by", "order", "limit", "offset",
    "as", "asc", "desc", "ascending", "descending", "distinct", "filter",
    "filter_limit", "true", "false", "null",
})

#: Every RQL keyword this module knows. Anything here and not in
#: :data:`READ_KEYWORDS` is refused wherever it appears as a bare word.
RQL_KEYWORDS: frozenset[str] = READ_KEYWORDS | frozenset({
    "update", "declare", "function", "match", "with", "edges",
})

#: Keywords refused at any depth.
DENIED_KEYWORDS: frozenset[str] = RQL_KEYWORDS - READ_KEYWORDS

#: JavaScript patch / side-effect helpers (lower-cased) refused as calls.
DENIED_FUNCTIONS: frozenset[str] = frozenset({
    "put", "del", "delete", "patch", "load_and_put", "incrementcounter",
    "deletecounter", "output", "eval", "cmpxchg_put", "timeseries_append",
})

#: Clause keywords whose top-level position the connector needs when it
#: composes a grid sort or a page window into a query.
CLAUSE_KEYWORDS: frozenset[str] = frozenset({
    "group", "where", "order", "load", "select", "include", "limit", "offset", "filter",
})

_PUNCT = set("(),.=<>!*+-/[]:")
_TWO_CHAR_OPS = ("<=", ">=", "!=", "==")


@dataclass(frozen=True)
class Token:
    """One lexed RQL token."""

    kind: str  # word | string | number | param | punct | semicolon | brace
    text: str
    pos: int
    depth: int  # parenthesis/bracket depth at the token


@dataclass(frozen=True)
class RqlStatement:
    """A guarded RQL statement and the top-level clause offsets in it."""

    text: str
    tokens: tuple[Token, ...]
    clauses: dict[str, int] = field(default_factory=dict)


def _refuse(reason: str) -> ReadOnlyQueryError:
    logger.warning("[ravendb read guard] refused: %s", reason)
    return ReadOnlyQueryError(f"RavenDB read-only guard: {reason}")


def _is_word_start(ch: str) -> bool:
    return ch.isalpha() or ch in "_@"


def _is_word_char(ch: str) -> bool:
    return ch.isalnum() or ch in "_@"


def tokenize(text: str) -> list[Token]:
    """Lex RQL text; raise ReadOnlyQueryError on anything it cannot read."""
    tokens: list[Token] = []
    i, n, depth = 0, len(text), 0
    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
            continue
        if text.startswith("//", i):
            end = text.find("\n", i)
            i = n if end == -1 else end + 1
            continue
        if text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end == -1:
                raise _refuse("unterminated block comment")
            i = end + 2
            continue
        if ch in "'\"`":
            j = i + 1
            while j < n and text[j] != ch:
                j += 2 if text[j] == "\\" else 1
            if j >= n:
                raise _refuse("unterminated string or quoted identifier")
            tokens.append(Token("string", text[i:j + 1], i, depth))
            i = j + 1
            continue
        if ch.isdigit():
            j = i
            while j < n and (text[j].isalnum() or text[j] in "._"):
                j += 1
            tokens.append(Token("number", text[i:j], i, depth))
            i = j
            continue
        if ch == "$":
            j = i + 1
            while j < n and (text[j].isalnum() or text[j] == "_"):
                j += 1
            if j == i + 1:
                raise _refuse(f"bare '$' at offset {i}")
            tokens.append(Token("param", text[i:j], i, depth))
            i = j
            continue
        if _is_word_start(ch):
            j = i + 1
            while j < n and _is_word_char(text[j]):
                j += 1
            tokens.append(Token("word", text[i:j], i, depth))
            i = j
            continue
        if ch == ";":
            tokens.append(Token("semicolon", ch, i, depth))
            i += 1
            continue
        if ch in "{}":
            tokens.append(Token("brace", ch, i, depth))
            i += 1
            continue
        two = text[i:i + 2]
        if two in _TWO_CHAR_OPS:
            tokens.append(Token("punct", two, i, depth))
            i += 2
            continue
        if ch in _PUNCT:
            if ch in "([":
                depth += 1
            elif ch in ")]":
                depth -= 1
                if depth < 0:
                    raise _refuse(f"unbalanced {ch!r} at offset {i}")
            tokens.append(Token("punct", ch, i, depth))
            i += 1
            continue
        raise _refuse(f"unexpected character {ch!r} at offset {i}")
    if depth != 0:
        raise _refuse("unbalanced parentheses or brackets")
    return tokens


def _check_tokens(tokens: list[Token]) -> None:
    for idx, tok in enumerate(tokens):
        if tok.kind == "brace":
            raise _refuse("braces open JavaScript (projections, update or function bodies)")
        if tok.kind != "word":
            continue
        prev = tokens[idx - 1] if idx else None
        if prev is not None and prev.kind == "punct" and prev.text == ".":
            continue  # property path segment
        word = tok.text.lower()
        if word in DENIED_KEYWORDS:
            raise _refuse(f"keyword {tok.text!r} is not allowed (offset {tok.pos})")
        nxt = tokens[idx + 1] if idx + 1 < len(tokens) else None
        if nxt is not None and nxt.kind == "punct" and nxt.text == "(" and word in DENIED_FUNCTIONS:
            raise _refuse(f"function {tok.text!r} is not allowed (offset {tok.pos})")


def _strip_trailing_semicolon(tokens: list[Token], text: str) -> tuple[list[Token], str]:
    semis = [i for i, t in enumerate(tokens) if t.kind == "semicolon"]
    if not semis:
        return tokens, text
    if semis != [len(tokens) - 1]:
        raise _refuse("only one statement is allowed")
    return tokens[:-1], text[:tokens[-1].pos]


def enforce_read_only_rql(query: Any) -> RqlStatement:
    """Validate one read-only RQL statement; return it with clause offsets."""
    if not isinstance(query, str):
        raise _refuse(f"RQL must be a string, got {type(query).__name__}")
    if not query.strip():
        raise _refuse("empty query")
    tokens, text = _strip_trailing_semicolon(tokenize(query), query)
    if not tokens:
        raise _refuse("empty query")
    first = tokens[0]
    if first.kind != "word" or first.text.lower() != "from":
        raise _refuse("a read starts with 'from'")
    _check_tokens(tokens)
    clauses: dict[str, int] = {}
    for idx, tok in enumerate(tokens):
        if tok.kind != "word" or tok.depth != 0:
            continue
        prev = tokens[idx - 1] if idx else None
        if prev is not None and prev.kind == "punct" and prev.text == ".":
            continue
        word = tok.text.lower()
        if word in CLAUSE_KEYWORDS and word not in clauses:
            clauses[word] = tok.pos
    return RqlStatement(text=text.rstrip(), tokens=tuple(tokens), clauses=clauses)


def is_read_only_rql(query: Any) -> bool:
    """Boolean form of :func:`enforce_read_only_rql` (True = accepted)."""
    try:
        enforce_read_only_rql(query)
    except ReadOnlyQueryError:
        return False
    return True


def enforce_rql_predicate(predicate: Any) -> str:
    """Validate a bare ``where`` predicate (used for ``analyze_column`` filters).

    It must lex, pass the token rules, and contain no top-level clause
    keyword or ``from`` — a predicate cannot open a new clause of the
    query it is spliced into.
    """
    if not isinstance(predicate, str) or not predicate.strip():
        raise _refuse("a predicate must be a non-empty string")
    tokens = tokenize(predicate)
    if any(t.kind == "semicolon" for t in tokens):
        raise _refuse("a predicate cannot end or chain statements")
    _check_tokens(tokens)
    for idx, tok in enumerate(tokens):
        prev = tokens[idx - 1] if idx else None
        after_dot = prev is not None and prev.kind == "punct" and prev.text == "."
        if tok.kind == "word" and not after_dot and tok.text.lower() in (
            CLAUSE_KEYWORDS | {"from", "by", "index"}
        ):
            raise _refuse(f"clause keyword {tok.text!r} is not allowed inside a predicate")
    return predicate.strip()


_FIELD_PATH_RE = re.compile(r"^[A-Za-z_@][\w@]*(\.[A-Za-z_@][\w@]*)*$")


def validate_field_path(path: Any) -> str:
    """Return ``path`` if it is a plain RQL field path (``a`` / ``a.b``)."""
    if not isinstance(path, str) or not _FIELD_PATH_RE.match(path):
        raise ValueError(f"invalid field path: {path!r}")
    if path.lower() in RQL_KEYWORDS:
        raise ValueError(f"field path {path!r} is an RQL keyword; it cannot be used unquoted")
    return path


__all__ = [
    "CLAUSE_KEYWORDS",
    "DENIED_FUNCTIONS",
    "DENIED_KEYWORDS",
    "READ_KEYWORDS",
    "RQL_KEYWORDS",
    "RqlStatement",
    "Token",
    "enforce_read_only_rql",
    "enforce_rql_predicate",
    "is_read_only_rql",
    "tokenize",
    "validate_field_path",
]
