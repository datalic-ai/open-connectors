"""Strict read-only guard for Azure Cosmos DB for NoSQL queries (Cosmos SQL).

The Cosmos query API only runs ``SELECT`` — writes go through separate item,
stored-procedure and trigger APIs this connector never calls. The guard is
still the first layer: it decides, before any network call, that the text is
one ``SELECT`` statement built only from read vocabulary, so a query the model
writes can never be routed anywhere else and a user-defined function (server
JavaScript) is never invoked.

Rules (an allowlist — anything not recognised is refused):

1. The text lexes cleanly: strings (single or double quoted, backslash
   escapes), identifiers, ``@parameters``, numbers, operators and brackets.
   An unterminated string, an unbalanced bracket, or a character outside the
   grammar is refused. Comments are not part of the Cosmos grammar and are
   refused rather than stripped.
2. Exactly one statement; one trailing ``;`` is dropped, anything after a
   ``;`` is refused.
3. The first word is ``SELECT``.
4. Every bare word that is a Cosmos reserved keyword must be in
   :data:`READ_KEYWORDS`; :data:`DENIED_KEYWORDS` are refused anywhere, at any
   nesting depth (subqueries, ``EXISTS``, ``ARRAY(...)``). Words after ``.``
   and inside ``["..."]`` are property names, not keywords.
5. Every function call must name a built-in in :data:`ALLOWED_FUNCTIONS`;
   ``udf.<name>(...)`` and any unknown function are refused.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_guard import ReadOnlyQueryError

logger = logging.getLogger(__name__)

#: Reserved words of the Cosmos NoSQL query language (plus write verbs other
#: SQL dialects use, so a model writing them gets a precise refusal).
RESERVED_KEYWORDS: frozenset[str] = frozenset({
    "AND", "ARRAY", "AS", "ASC", "BETWEEN", "BY", "CASE", "CAST", "CONVERT",
    "CROSS", "DESC", "DISTINCT", "ELSE", "END", "ESCAPE", "EXISTS", "FALSE",
    "FOR", "FROM", "GROUP", "HAVING", "IN", "INNER", "INSERT", "INTO", "IS",
    "JOIN", "LEFT", "LIKE", "LIMIT", "NOT", "NULL", "OFFSET", "ON", "OR",
    "ORDER", "OUTER", "OVER", "RIGHT", "SELECT", "SET", "THEN", "TOP", "TRUE",
    "UDF", "UNDEFINED", "UPDATE", "VALUE", "WHEN", "WHERE", "WITH", "RANK",
    "DELETE", "REPLACE", "UPSERT", "CREATE", "DROP", "ALTER", "TRUNCATE",
    "MERGE", "EXEC", "EXECUTE", "GRANT", "REVOKE", "PATCH", "CALL",
})

#: Keywords a read query may use.
READ_KEYWORDS: frozenset[str] = frozenset({
    "SELECT", "VALUE", "TOP", "DISTINCT", "FROM", "IN", "JOIN", "WHERE",
    "ORDER", "GROUP", "BY", "ASC", "DESC", "OFFSET", "LIMIT", "AS", "AND",
    "OR", "NOT", "BETWEEN", "LIKE", "ESCAPE", "EXISTS", "ARRAY", "TRUE",
    "FALSE", "NULL", "UNDEFINED", "RANK",
})

#: Keywords refused anywhere (write, DDL, admin, procedure execution).
DENIED_KEYWORDS: frozenset[str] = frozenset({
    "INSERT", "UPDATE", "DELETE", "REPLACE", "UPSERT", "CREATE", "DROP",
    "ALTER", "TRUNCATE", "MERGE", "EXEC", "EXECUTE", "GRANT", "REVOKE", "SET",
    "PATCH", "CALL", "INTO",
})

#: Built-in system functions (upper-cased; Cosmos matches them case-insensitively).
ALLOWED_FUNCTIONS: frozenset[str] = frozenset(name.upper() for name in (
    # Aggregates
    "COUNT", "SUM", "MIN", "MAX", "AVG", "MakeList", "MakeSet",
    # Type checking
    "IS_ARRAY", "IS_BOOL", "IS_DEFINED", "IS_FINITE_NUMBER", "IS_INTEGER",
    "IS_NULL", "IS_NUMBER", "IS_OBJECT", "IS_PRIMITIVE", "IS_STRING",
    # Math
    "ABS", "ACOS", "ASIN", "ATAN", "ATN2", "CEILING", "COS", "COT", "DEGREES",
    "EXP", "FLOOR", "LOG", "LOG10", "NumberBin", "PI", "POWER", "RADIANS",
    "RAND", "ROUND", "SIGN", "SIN", "SQRT", "SQUARE", "TAN", "TRUNC",
    "IntAdd", "IntBitAnd", "IntBitLeftShift", "IntBitNot", "IntBitOr",
    "IntBitRightShift", "IntBitXor", "IntDiv", "IntMod", "IntMul", "IntSub",
    # Strings
    "CONCAT", "CONTAINS", "ENDSWITH", "INDEX_OF", "LEFT", "LENGTH", "LOWER",
    "LTRIM", "REGEXMATCH", "REPLACE", "REPLICATE", "REVERSE", "RIGHT", "RTRIM",
    "STARTSWITH", "StringEquals", "StringJoin", "StringSplit", "StringToArray",
    "StringToBoolean", "StringToNull", "StringToNumber", "StringToObject",
    "SUBSTRING", "ToString", "TRIM", "UPPER",
    # Arrays / objects
    "ARRAY_CONCAT", "ARRAY_CONTAINS", "ARRAY_CONTAINS_ALL", "ARRAY_CONTAINS_ANY",
    "ARRAY_LENGTH", "ARRAY_SLICE", "SetIntersect", "SetUnion", "ObjectToArray",
    "CHOOSE", "IIF",
    # Date and time
    "DateTimeAdd", "DateTimeBin", "DateTimeDiff", "DateTimeFormat",
    "DateTimeFromParts", "DateTimePart", "DateTimeToTicks",
    "DateTimeToTimestamp", "GetCurrentDateTime", "GetCurrentDateTimeStatic",
    "GetCurrentTicks", "GetCurrentTicksStatic", "GetCurrentTimestamp",
    "GetCurrentTimestampStatic", "TicksToDateTime", "TimestampToDateTime",
    # Spatial
    "ST_AREA", "ST_DISTANCE", "ST_INTERSECTS", "ST_ISVALID",
    "ST_ISVALIDDETAILED", "ST_WITHIN",
    # Search / vector
    "FullTextContains", "FullTextContainsAll", "FullTextContainsAny",
    "FullTextScore", "RRF", "VectorDistance",
    # Item metadata
    "DOCUMENTID",
))

#: Keywords that may be directly followed by ``(`` (they are not function calls).
_PAREN_KEYWORDS = frozenset({
    "EXISTS", "ARRAY", "IN", "NOT", "AND", "OR", "FROM", "WHERE", "SELECT",
    "VALUE", "BY", "BETWEEN", "LIKE", "JOIN", "DISTINCT", "AS", "RANK", "TOP",
    "OFFSET", "LIMIT",
})

_TOKEN_RE = re.compile(
    r"""
    (?P<ws>\s+)
  | (?P<comment>--|/\*)
  | (?P<param>@[A-Za-z_][A-Za-z0-9_]*)
  | (?P<num>(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)
  | (?P<ident>[A-Za-z_][A-Za-z0-9_]*)
  | (?P<op>!=|<>|<=|>=|\?\?|\|\||[=<>+\-*/%&|^~?:])
  | (?P<punct>[(),.\[\]{};])
    """,
    re.VERBOSE,
)

_BRACKETS = {"(": ")", "[": "]", "{": "}"}


@dataclass(frozen=True)
class Token:
    """One lexed token. ``depth`` is the bracket depth it sits at."""

    kind: str  # str | ident | param | num | op | punct
    text: str
    depth: int


@dataclass(frozen=True)
class CosmosStatement:
    """A guard-approved statement and its tokens (for top-level clause checks)."""

    text: str
    tokens: tuple[Token, ...]

    def has_top_level(self, keyword: str) -> bool:
        """True when ``keyword`` appears as a keyword outside any brackets."""
        upper = keyword.upper()
        for i, tok in enumerate(self.tokens):
            if tok.depth == 0 and tok.kind == "ident" and tok.text.upper() == upper:
                if i > 0 and self.tokens[i - 1].text == ".":
                    continue
                return True
        return False

    def from_alias(self) -> str | None:
        """Alias of the top-level FROM source (``FROM c`` / ``FROM root r``)."""
        toks = self.tokens
        for i, tok in enumerate(toks):
            if tok.depth == 0 and tok.kind == "ident" and tok.text.upper() == "FROM":
                rest = [t for t in toks[i + 1:] if t.depth == 0]
                if not rest or rest[0].kind != "ident":
                    return None
                name = rest[0].text
                if len(rest) > 1 and rest[1].kind == "ident":
                    nxt = rest[1].text
                    if nxt.upper() == "AS" and len(rest) > 2 and rest[2].kind == "ident":
                        return rest[2].text
                    if nxt.upper() not in RESERVED_KEYWORDS:
                        return nxt
                return name
        return None


def _refuse(reason: str) -> ReadOnlyQueryError:
    logger.warning("[cosmos read guard] refused: %s", reason)
    return ReadOnlyQueryError(f"Cosmos DB read-only guard: {reason}")


def _read_string(text: str, i: int) -> int:
    quote = text[i]
    j = i + 1
    while j < len(text):
        ch = text[j]
        if ch == "\\":
            j += 2
            continue
        if ch == quote:
            return j + 1
        j += 1
    raise _refuse("unterminated string literal")


def tokenize(text: str) -> list[Token]:
    """Lex Cosmos SQL text; raise ``ReadOnlyQueryError`` on anything unknown."""
    tokens: list[Token] = []
    stack: list[str] = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch in ("'", '"'):
            end = _read_string(text, i)
            tokens.append(Token("str", text[i:end], len(stack)))
            i = end
            continue
        m = _TOKEN_RE.match(text, i)
        if not m:
            raise _refuse(f"unexpected character {ch!r} at position {i}")
        kind = m.lastgroup
        value = m.group(0)
        i = m.end()
        if kind == "ws":
            continue
        if kind == "comment":
            raise _refuse("comments are not part of the Cosmos query grammar")
        if kind == "punct" and value in _BRACKETS:
            tokens.append(Token(kind, value, len(stack)))
            stack.append(_BRACKETS[value])
            continue
        if kind == "punct" and value in (")", "]", "}"):
            if not stack or stack.pop() != value:
                raise _refuse(f"unbalanced {value!r}")
            tokens.append(Token(kind, value, len(stack)))
            continue
        tokens.append(Token(kind, value, len(stack)))
    if stack:
        raise _refuse("unbalanced brackets")
    return tokens


def enforce_read_only_cosmos(query: Any) -> CosmosStatement:
    """Return the approved statement, or raise ``ReadOnlyQueryError``."""
    if not isinstance(query, str):
        raise _refuse(f"query must be a string; got {type(query).__name__}")
    if not query.strip():
        raise _refuse("empty query")
    tokens = tokenize(query)
    # One statement: a single trailing ';' is tolerated and dropped.
    text = query.strip()
    if tokens and tokens[-1].text == ";":
        tokens = tokens[:-1]
        text = text[:-1].rstrip()
    if any(t.kind == "punct" and t.text == ";" for t in tokens):
        raise _refuse("multiple statements are not allowed")
    if not tokens:
        raise _refuse("empty query")
    first = tokens[0]
    if first.kind != "ident" or first.text.upper() != "SELECT":
        raise _refuse(f"a read query starts with SELECT, not {first.text!r}")

    for i, tok in enumerate(tokens):
        if tok.kind != "ident":
            continue
        prev = tokens[i - 1] if i > 0 else None
        nxt = tokens[i + 1] if i + 1 < len(tokens) else None
        upper = tok.text.upper()
        if prev is not None and prev.text == ".":
            # A property name — but `c.f(...)` is not Cosmos syntax.
            if nxt is not None and nxt.text == "(":
                raise _refuse(f"method-style call {tok.text!r}( is not allowed")
            continue
        if upper == "UDF":
            raise _refuse("user-defined functions (udf.*) are not allowed on a read-only connection")
        if nxt is not None and nxt.text == "(" and upper in ALLOWED_FUNCTIONS:
            # Built-ins that share a name with a reserved word (REPLACE, LEFT,
            # RIGHT) are calls here, not clauses.
            continue
        if upper in DENIED_KEYWORDS:
            raise _refuse(f"{upper} is a write/admin keyword; this connection only reads")
        if upper in RESERVED_KEYWORDS and upper not in READ_KEYWORDS:
            raise _refuse(f"keyword {upper} is not allowed in a read query")
        if nxt is not None and nxt.text == "(" and upper not in _PAREN_KEYWORDS:
            if upper not in ALLOWED_FUNCTIONS:
                raise _refuse(f"function {tok.text!r} is not an allowed built-in function")
    return CosmosStatement(text=text, tokens=tuple(tokens))


def is_read_only_cosmos(query: Any) -> bool:
    """Boolean form of :func:`enforce_read_only_cosmos`."""
    try:
        enforce_read_only_cosmos(query)
    except ReadOnlyQueryError:
        return False
    return True


__all__ = [
    "ALLOWED_FUNCTIONS",
    "CosmosStatement",
    "DENIED_KEYWORDS",
    "READ_KEYWORDS",
    "RESERVED_KEYWORDS",
    "Token",
    "enforce_read_only_cosmos",
    "is_read_only_cosmos",
    "tokenize",
]
