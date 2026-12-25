"""Read-only guard for Couchbase SQL++ (N1QL).

Fails closed. The text is lexed here — single- and double-quoted string
literals (backslash and doubled-quote escapes), backtick identifiers,
``--`` and ``/* */`` comments, ``$name`` / ``$1`` / ``?`` parameters,
numbers, words and punctuation — and then checked:

1. Anything the lexer does not recognise is refused: an unterminated
   string / identifier / comment, an unbalanced bracket, or a character
   outside the vocabulary (non-ASCII letters outside literals included,
   so look-alike keywords cannot slip through).
2. Exactly one statement; a single trailing ``;`` is accepted.
3. The statement starts with ``SELECT``, ``WITH``, ``(``, ``INFER``
   (samples documents to describe a collection — read only) or
   ``EXPLAIN`` followed by a read. ``EXPLAIN`` never executes in SQL++.
4. Every bare word that is a write / DDL / transaction / admin keyword
   (:data:`DENIED_KEYWORDS`) is refused wherever it appears — in a
   subquery, a CTE, a ``LET`` binding. ``BUILD`` is refused when followed
   by ``INDEX`` (``USE HASH(BUILD)`` is a read join hint); ``NEXT VALUE``
   (a sequence bump) is refused. A word right after ``.`` is a field.
5. Every function call must be a built-in on :data:`BUILTIN_FUNCTIONS`.
   User-defined functions (bare, ``scope.fn()`` or ``ns:bucket.scope.fn()``)
   can run JavaScript or further statements, so any call that is not a
   known built-in is refused. ``CURL()`` (outbound HTTP) and
   ``EVALUATE()`` (runs a statement string) are deliberately absent.

The connector also sends every request with ``readonly: true``, so the
query service itself refuses any statement that would mutate data.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_guard import ReadOnlyQueryError

logger = logging.getLogger(__name__)

#: Words a statement may start with.
START_KEYWORDS: frozenset[str] = frozenset({"SELECT", "WITH", "EXPLAIN", "INFER"})

#: Keywords that write, change DDL, control transactions, prepare/execute
#: statements or administer the cluster. Refused anywhere.
DENIED_KEYWORDS: frozenset[str] = frozenset({
    "INSERT", "UPSERT", "UPDATE", "DELETE", "MERGE", "RETURNING", "INTO",
    "CREATE", "DROP", "ALTER", "GRANT", "REVOKE",
    "PREPARE", "EXECUTE", "FUNCTION",
    "BEGIN", "START", "COMMIT", "ROLLBACK", "SAVEPOINT", "TRANSACTION", "WORK",
    "SET", "UNSET", "ADVISE", "ANALYZE", "STATISTICS", "NEXTVAL",
})

#: Reserved words that may appear in a read. A reserved word followed by
#: ``(`` is syntax (``IN (``, ``USE INDEX (``, ``OVER (``), not a call.
READ_KEYWORDS: frozenset[str] = frozenset({
    "SELECT", "DISTINCT", "ALL", "RAW", "ELEMENT", "VALUE", "FROM", "AS", "USE",
    "KEYS", "KEY", "INDEX", "USING", "GSI", "FTS", "HASH", "BUILD", "PROBE", "NL",
    "JOIN", "INNER", "LEFT", "RIGHT", "OUTER", "NEST", "UNNEST", "FLATTEN", "ON",
    "LET", "LETTING", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "ASC", "DESC",
    "NULLS", "FIRST", "LAST", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT",
    "WITH", "RECURSIVE", "AND", "OR", "NOT", "IN", "WITHIN", "IS", "NULL", "MISSING",
    "VALUED", "KNOWN", "TRUE", "FALSE", "LIKE", "BETWEEN", "EXISTS", "CASE", "WHEN",
    "THEN", "ELSE", "END", "ANY", "SOME", "EVERY", "SATISFIES", "ARRAY", "FOR",
    "OBJECT", "OVER", "PARTITION", "ROWS", "RANGE", "GROUPS", "UNBOUNDED",
    "PRECEDING", "FOLLOWING", "CURRENT", "ROW", "EXCLUDE", "TIES", "OTHERS", "NO",
    "RESPECT", "IGNORE", "WINDOW", "FILTER", "COLLATE", "ESCAPE", "EXPLAIN",
    "INFER", "KEYSPACE", "COLLECTION", "NAMESPACE", "PRIMARY", "SCOPE", "TO",
    "OPTIONS", "CYCLE", "RESTRICT", "PREV", "PREVIOUS", "VALUES",
})

#: Built-in SQL++ functions (lower case). Anything else followed by ``(``
#: is treated as a user-defined function and refused.
BUILTIN_FUNCTIONS: frozenset[str] = frozenset({
    # aggregates
    "array_agg", "avg", "count", "countn", "max", "mean", "median", "min",
    "stddev", "stddev_pop", "stddev_samp", "sum", "variance", "variance_pop",
    "variance_samp", "var_pop", "var_samp",
    # window
    "row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile",
    "lag", "lead", "first_value", "last_value", "nth_value", "ratio_to_report",
    # arrays
    "array_append", "array_avg", "array_binary_search", "array_concat",
    "array_contains", "array_count", "array_distinct", "array_except",
    "array_flatten", "array_ifnull", "array_insert", "array_intersect",
    "array_length", "array_max", "array_min", "array_move", "array_position",
    "array_prepend", "array_put", "array_range", "array_remove", "array_repeat",
    "array_replace", "array_reverse", "array_sort", "array_star", "array_sum",
    "array_symdiff", "array_symdiff1", "array_symdiffn", "array_union",
    # bitwise
    "bitand", "bitclear", "bitnot", "bitor", "bitset", "bitshift", "bittest",
    "isbitset", "bitxor",
    # comparison / conditional
    "greatest", "least", "ifmissing", "ifmissingornull", "ifnull", "missingif",
    "nullif", "ifinf", "ifnan", "ifnanorinf", "nanif", "neginfif", "posinfif",
    "coalesce", "nvl", "nvl2", "decode",
    # dates
    "clock_millis", "clock_str", "clock_local", "clock_tz", "clock_utc",
    "date_add_millis", "date_add_str", "date_diff_millis", "date_diff_str",
    "date_diff_abs_millis", "date_diff_abs_str", "date_format_str",
    "date_part_millis", "date_part_str", "date_range_millis", "date_range_str",
    "date_trunc_millis", "date_trunc_str", "duration_to_str", "millis",
    "millis_to_local", "millis_to_str", "millis_to_tz", "millis_to_utc",
    "millis_to_zone_name", "now_local", "now_millis", "now_str", "now_tz",
    "now_utc", "str_to_duration", "str_to_millis", "str_to_tz", "str_to_utc",
    "str_to_zone_name", "weekday_millis", "weekday_str",
    # json / meta
    "decode_json", "encode_json", "encoded_size", "poly_length", "json_decode",
    "json_encode", "base64", "base64_encode", "base64_decode", "meta", "uuid",
    "version", "min_version", "current_users", "ds_version", "node_name",
    # numbers
    "abs", "acos", "asin", "atan", "atan2", "ceil", "cos", "degrees", "e", "exp",
    "ln", "log", "floor", "idiv", "imod", "nan", "neginf", "pi", "posinf", "power",
    "radians", "random", "round", "sign", "sin", "sqrt", "tan", "trunc",
    # objects
    "object_add", "object_concat", "object_field", "object_inner_pairs",
    "object_inner_values", "object_length", "object_names", "object_pairs",
    "object_pairs_nested", "object_paths", "object_put", "object_remove",
    "object_rename", "object_replace", "object_unwrap", "object_values",
    "object_extract",
    # patterns
    "regexp_contains", "regexp_like", "regexp_matches", "regexp_position",
    "regexp_position0", "regexp_position1", "regexp_replace", "regexp_split",
    "regex_contains", "regex_like", "regex_matches", "regex_position",
    "regex_position0", "regex_position1", "regex_replace", "regex_split",
    # strings
    "concat", "concat2", "contains", "initcap", "length", "lower", "ltrim", "mask",
    "position", "position0", "position1", "repeat", "replace", "reverse", "rtrim",
    "split", "substr", "substr0", "substr1", "suffixes", "title", "tokens", "trim",
    "upper", "lpad", "rpad", "url_encode", "url_decode", "format_str",
    # types
    "isarray", "isatom", "isbinary", "isboolean", "isnumber", "isobject",
    "isstring", "is_array", "is_atom", "is_binary", "is_boolean", "is_number",
    "is_object", "is_string", "type", "typename", "toarray", "toatom",
    "toboolean", "tonumber", "toobject", "tostring", "to_array", "to_atom",
    "to_boolean", "to_number", "to_object", "to_string",
    # tokens / search
    "contains_token", "contains_token_like", "contains_token_regexp", "search",
    "search_meta", "search_score",
})

_MULTI_PUNCT = ("==", "!=", "<>", "<=", ">=", "||")
_SINGLE_PUNCT = set("()[]{},.;:*+-/%=<>?")
_WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_PARAM_RE = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*|\d+)")
_NUMBER_RE = re.compile(r"(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?")


@dataclass(frozen=True)
class Token:
    """One lexical token: ``kind`` is word / ident / string / number / param / punct."""

    kind: str
    value: str
    pos: int

    @property
    def upper(self) -> str:
        """Upper-cased value, for keyword comparison."""
        return self.value.upper()


def _refuse(reason: str, text: str) -> ReadOnlyQueryError:
    logger.warning("[couchbase read guard] refused: %s | %.200r", reason, text)
    return ReadOnlyQueryError(f"Read-only SQL++ guard refused the query: {reason}")


def _scan_string(text: str, i: int, quote: str, what: str) -> int:
    """Index just past a quoted run (backslash escapes and doubled quotes)."""
    j, n = i + 1, len(text)
    while j < n:
        ch = text[j]
        if ch == "\\":
            j += 2
            continue
        if ch == quote:
            if j + 1 < n and text[j + 1] == quote:
                j += 2
                continue
            return j + 1
        j += 1
    raise _refuse(f"unterminated {what}", text)


def tokenize(text: str) -> list[Token]:
    """Lex SQL++ into tokens; raise ReadOnlyQueryError on anything unknown."""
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
        if c in ("'", '"'):
            j = _scan_string(text, i, c, "string literal")
            tokens.append(Token("string", text[i:j], i))
            i = j
            continue
        if c == "`":
            j = _scan_string(text, i, "`", "backtick identifier")
            tokens.append(Token("ident", text[i:j], i))
            i = j
            continue
        if c == "$":
            m = _PARAM_RE.match(text, i)
            if not m:
                raise _refuse(f"bad parameter at position {i}", text)
            tokens.append(Token("param", m.group(0), i))
            i = m.end()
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


def _check_brackets(tokens: list[Token], text: str) -> None:
    pairs = {")": "(", "]": "[", "}": "{"}
    stack: list[str] = []
    for t in tokens:
        if t.kind != "punct":
            continue
        if t.value in "([{":
            stack.append(t.value)
        elif t.value in pairs:
            if not stack or stack.pop() != pairs[t.value]:
                raise _refuse(f"unbalanced {t.value!r} at position {t.pos}", text)
    if stack:
        raise _refuse("unbalanced brackets", text)


def _first_word(tokens: list[Token]) -> Token | None:
    for t in tokens:
        if t.kind == "punct" and t.value == "(":
            continue
        return t
    return None


def _is_punct(t: Token | None, value: str) -> bool:
    return t is not None and t.kind == "punct" and t.value == value


def enforce_read_only_sqlpp(statement: Any) -> str:
    """Return the statement (trailing ``;`` stripped) if it is a single read; else raise."""
    if not isinstance(statement, str):
        raise _refuse(f"expected a SQL++ string, got {type(statement).__name__}", repr(statement))
    tokens = tokenize(statement)
    if not tokens:
        raise _refuse("empty statement", statement)
    for idx, t in enumerate(tokens):
        if _is_punct(t, ";") and idx != len(tokens) - 1:
            raise _refuse("more than one statement", statement)
    body = tokens[:-1] if _is_punct(tokens[-1], ";") else tokens
    if not body:
        raise _refuse("empty statement", statement)
    _check_brackets(body, statement)

    first = _first_word(body)
    if first is None or first.kind != "word" or first.upper not in START_KEYWORDS:
        shown = first.value if first is not None else "("
        raise _refuse(
            f"statement must start with SELECT, WITH, EXPLAIN or INFER, not {shown!r}", statement
        )
    if first.upper in ("EXPLAIN", "INFER") and body[0] is not first:
        raise _refuse(f"{first.upper} cannot be parenthesised", statement)
    if first.upper == "EXPLAIN":
        rest = _first_word(body[1:])
        if rest is None or rest.kind != "word" or rest.upper not in ("SELECT", "WITH"):
            raise _refuse("EXPLAIN must be followed by a SELECT or WITH query", statement)

    for idx, t in enumerate(body):
        if t.kind != "word":
            continue
        prev = body[idx - 1] if idx > 0 else None
        nxt = body[idx + 1] if idx + 1 < len(body) else None
        after_dot = _is_punct(prev, ".")
        up = t.upper
        if not after_dot:
            if up in DENIED_KEYWORDS:
                raise _refuse(f"keyword {up} is not allowed on a read-only connection", statement)
            if up == "BUILD" and nxt is not None and nxt.kind == "word" and nxt.upper == "INDEX":
                raise _refuse("BUILD INDEX is not allowed on a read-only connection", statement)
            if up == "NEXT" and nxt is not None and nxt.kind == "word" and nxt.upper == "VALUE":
                raise _refuse("NEXT VALUE advances a sequence; not allowed", statement)
        if not _is_punct(nxt, "("):
            continue
        if after_dot:
            raise _refuse(
                f"qualified function call {t.value}() — user-defined functions are not allowed",
                statement,
            )
        if _is_punct(prev, ":"):
            before = body[idx - 2] if idx >= 2 else None
            if before is not None and before.kind in ("word", "ident"):
                raise _refuse(
                    f"namespaced function call {t.value}() — user-defined functions are not allowed",
                    statement,
                )
        if up in READ_KEYWORDS:
            continue
        if t.value.lower() not in BUILTIN_FUNCTIONS:
            raise _refuse(
                f"{t.value}() is not a built-in SQL++ function; user-defined and "
                "side-effecting functions are not allowed",
                statement,
            )
    # A backtick identifier followed by "(" is a quoted function name — only UDFs need that.
    for idx, t in enumerate(body[:-1]):
        if t.kind == "ident" and _is_punct(body[idx + 1], "("):
            raise _refuse(f"quoted function call {t.value}() is not allowed", statement)

    text = statement.strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    return text


def is_read_only_sqlpp(statement: Any) -> bool:
    """Boolean form of :func:`enforce_read_only_sqlpp`."""
    try:
        enforce_read_only_sqlpp(statement)
    except ReadOnlyQueryError:
        return False
    return True


def statement_kind(statement: str) -> str:
    """Leading keyword of an already-guarded statement (SELECT/WITH/EXPLAIN/INFER)."""
    first = _first_word(tokenize(statement))
    if first is None or first.kind != "word":
        raise ValueError(f"unknown statement kind for {statement!r}")
    return first.upper


__all__ = [
    "BUILTIN_FUNCTIONS",
    "DENIED_KEYWORDS",
    "READ_KEYWORDS",
    "START_KEYWORDS",
    "Token",
    "enforce_read_only_sqlpp",
    "is_read_only_sqlpp",
    "statement_kind",
    "tokenize",
]
