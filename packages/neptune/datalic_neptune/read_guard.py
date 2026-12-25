"""Strict read-only guards for the two Neptune query languages.

Amazon Neptune answers openCypher and Gremlin on the same cluster. Neither
endpoint has a "read-only request" switch (only a reader instance or an
IAM policy without write actions does), so the connector proves a query is
a read before sending it.

**openCypher** — the text is lexed (strings, backticked names, comments,
parameters) and decided on tokens:

* exactly one statement (a single trailing ``;`` is tolerated);
* it starts with ``MATCH`` / ``OPTIONAL`` / ``WITH`` / ``UNWIND`` /
  ``RETURN``;
* every reserved word must be on the read allowlist — ``CREATE``,
  ``MERGE``, ``DELETE``, ``DETACH``, ``SET``, ``REMOVE``, ``DROP``,
  ``FOREACH``, ``CALL``, ``LOAD`` (and every other non-read keyword) are
  refused at any depth. Words after ``.`` (property keys), after ``:``
  (labels / relationship types) and map keys are names, not keywords;
* namespaced function calls (``x.y(...)``) are refused except the temporal
  constructors.

**Gremlin** — the text is parsed as a traversal, not matched by regex:

* the root must be the traversal source ``g``; any other root
  (``graph.``, ``System.``, ``Runtime``, ``new ...``) is refused;
* every step must be on the read-step allowlist; write / side-effect /
  compute / I/O steps (``addV``, ``addE``, ``property``, ``drop``,
  ``sideEffect``, ``io``, ``call``, ``program``, ``mergeV``, ``mergeE``,
  ``withComputer``, ...) and any unknown step are refused, including inside
  anonymous child traversals (``__.``) and step arguments;
* closures / lambdas (``{ }``, ``Lambda``), assignments, comments,
  ``;`` statement chains and Groovy string interpolation (``"${...}"``)
  are refused.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_guard import ReadOnlyQueryError

logger = logging.getLogger(__name__)


def _refuse(lang: str, reason: str) -> ReadOnlyQueryError:
    logger.warning("[neptune %s read guard] refused: %s", lang, reason)
    return ReadOnlyQueryError(f"Read-only {lang} guard refused the query: {reason}")


# ---------------------------------------------------------------------------
# openCypher
# ---------------------------------------------------------------------------

CYPHER_START_KEYWORDS: frozenset[str] = frozenset({
    "MATCH", "OPTIONAL", "WITH", "UNWIND", "RETURN",
})

CYPHER_READ_KEYWORDS: frozenset[str] = frozenset({
    "MATCH", "OPTIONAL", "WHERE", "RETURN", "WITH", "UNWIND", "ORDER", "BY", "SKIP",
    "LIMIT", "DISTINCT", "AS", "AND", "OR", "NOT", "XOR", "IN", "IS", "NULL", "TRUE",
    "FALSE", "CASE", "WHEN", "THEN", "ELSE", "END", "STARTS", "ENDS", "CONTAINS",
    "ASC", "DESC", "ASCENDING", "DESCENDING", "UNION", "ALL", "EXISTS",
})

#: Write / procedure / admin keywords named explicitly (refused anywhere).
CYPHER_WRITE_KEYWORDS: frozenset[str] = frozenset({
    "CREATE", "MERGE", "DELETE", "DETACH", "SET", "REMOVE", "DROP", "FOREACH",
    "CALL", "LOAD",
})

#: Every reserved openCypher word. In this set but not in the read
#: allowlist → refused.
CYPHER_RESERVED_KEYWORDS: frozenset[str] = CYPHER_READ_KEYWORDS | CYPHER_WRITE_KEYWORDS | frozenset({  # noqa: E501
    "YIELD", "CSV", "USING", "PERIODIC", "COMMIT", "CONSTRAINT", "INDEX", "ON", "FROM",
    "HEADERS", "FIELDTERMINATOR", "ADD", "DO", "FOR", "MANDATORY", "OF", "REQUIRE",
    "SCALAR", "UNIQUE", "USE", "EXPLAIN", "PROFILE", "TRANSACTIONS", "GRANT", "REVOKE",
    "DENY", "ALTER", "RENAME", "SHOW", "TERMINATE", "START", "STOP",
})

#: Namespaces whose functions are pure value constructors.
CYPHER_ALLOWED_NAMESPACES: frozenset[str] = frozenset({
    "datetime", "date", "time", "localtime", "localdatetime", "duration",
})

#: Clause keywords a standalone filter expression may not contain.
CYPHER_CLAUSE_KEYWORDS: frozenset[str] = frozenset({
    "MATCH", "OPTIONAL", "RETURN", "WITH", "UNWIND", "ORDER", "SKIP", "LIMIT", "UNION",
}) | CYPHER_WRITE_KEYWORDS

_WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_CY_NUM_RE = re.compile(r"(?:0x[0-9A-Fa-f]+|\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?)")
_CY_PUNCT = ("<>", "<=", ">=", "=~", "..", "+=", "->", "<-", "(", ")", "[", "]", "{", "}",
             ",", ".", ":", "|", "+", "-", "*", "/", "%", "^", "<", ">", "=")
_OPEN = {"(": ")", "[": "]", "{": "}"}


@dataclass(frozen=True)
class Token:
    """One lexed token."""

    kind: str  # word | qname | string | number | param | punct | semi
    text: str
    pos: int


def tokenize_cypher(text: str) -> list[Token]:
    """Lex openCypher text; comments are dropped. Raises on malformed input."""
    out: list[Token] = []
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
                raise _refuse("openCypher", "unterminated block comment")
            i = end + 2
            continue
        if ch in ("'", '"'):
            j = i + 1
            while j < n and text[j] != ch:
                j += 2 if text[j] == "\\" else 1
            if j >= n:
                raise _refuse("openCypher", "unterminated string literal")
            out.append(Token("string", text[i:j + 1], i))
            i = j + 1
            continue
        if ch == "`":
            end = text.find("`", i + 1)
            if end < 0:
                raise _refuse("openCypher", "unterminated backticked name")
            out.append(Token("qname", text[i + 1:end], i))
            i = end + 1
            continue
        if ch == "$":
            m = _WORD_RE.match(text, i + 1)
            if not m:
                raise _refuse("openCypher", f"malformed parameter at offset {i}")
            out.append(Token("param", m.group(0), i))
            i = m.end()
            continue
        if ch == ";":
            out.append(Token("semi", ";", i))
            i += 1
            continue
        if ch.isdigit() or (ch == "." and i + 1 < n and text[i + 1].isdigit()):
            m = _CY_NUM_RE.match(text, i)
            assert m is not None
            out.append(Token("number", m.group(0), i))
            i = m.end()
            continue
        m = _WORD_RE.match(text, i)
        if m:
            out.append(Token("word", m.group(0), i))
            i = m.end()
            continue
        for p in _CY_PUNCT:
            if text.startswith(p, i):
                out.append(Token("punct", p, i))
                i += len(p)
                break
        else:
            raise _refuse("openCypher", f"unexpected character {ch!r} at offset {i}")
    return out


def _check_brackets(lang: str, tokens: list[Token]) -> None:
    stack: list[str] = []
    for t in tokens:
        if t.kind != "punct":
            continue
        if t.text in _OPEN:
            stack.append(_OPEN[t.text])
        elif t.text in (")", "]", "}"):
            if not stack or stack.pop() != t.text:
                raise _refuse(lang, f"unbalanced bracket {t.text!r} at offset {t.pos}")
    if stack:
        raise _refuse(lang, "unbalanced brackets")


def _cypher_is_name(tokens: list[Token], i: int) -> bool:
    """True when the word at ``i`` is a property key, label or map key."""
    prev = tokens[i - 1] if i > 0 else None
    nxt = tokens[i + 1] if i + 1 < len(tokens) else None
    if prev is not None and prev.kind == "punct" and prev.text in (".", ":", "|"):
        # `.prop`, `:Label`, `:TYPE|OTHER`
        if prev.text != "|" or (i >= 2 and tokens[i - 2].kind in ("word", "qname")):
            return True
    if (nxt is not None and nxt.kind == "punct" and nxt.text == ":"
            and prev is not None and prev.kind == "punct" and prev.text in ("{", ",")):
        return True
    return False


def _strip_trailing_semi(lang: str, tokens: list[Token]) -> list[Token]:
    semis = [i for i, t in enumerate(tokens) if t.kind == "semi"]
    if not semis:
        return tokens
    if semis == [len(tokens) - 1]:
        return tokens[:-1]
    raise _refuse(lang, "only one statement may be sent (';' found mid-query)")


def _check_cypher_tokens(tokens: list[Token]) -> None:
    for i, t in enumerate(tokens):
        if t.kind != "word" or _cypher_is_name(tokens, i):
            continue
        upper = t.text.upper()
        if upper in CYPHER_WRITE_KEYWORDS:
            raise _refuse("openCypher", f"write clause {upper} is not allowed")
        if upper in CYPHER_RESERVED_KEYWORDS and upper not in CYPHER_READ_KEYWORDS:
            raise _refuse("openCypher", f"keyword {upper} is not allowed")
    # Namespaced calls (`a.b(...)`, `a.b.c(...)`): only temporal constructors.
    for i, t in enumerate(tokens):
        if not (t.kind == "punct" and t.text == "(" and i >= 2):
            continue
        dot = tokens[i - 2]
        if tokens[i - 1].kind != "word" or dot.kind != "punct" or dot.text != ".":
            continue
        parts = [tokens[i - 1].text]
        j = i - 2
        while j >= 1 and tokens[j].text == "." and tokens[j - 1].kind == "word":
            parts.insert(0, tokens[j - 1].text)
            j -= 2
        name = ".".join(parts)
        if len(parts) != 2 or parts[0].lower() not in CYPHER_ALLOWED_NAMESPACES:
            raise _refuse("openCypher", f"namespaced function {name}() is not allowed")


def enforce_read_only_opencypher(query: Any) -> str:
    """Return the openCypher text (trailing ``;`` removed) when it is one read."""
    if not isinstance(query, str):
        raise _refuse("openCypher", f"query must be a string, got {type(query).__name__}")
    text = query.strip()
    if not text:
        raise _refuse("openCypher", "empty query")
    tokens = _strip_trailing_semi("openCypher", tokenize_cypher(text))
    if not tokens:
        raise _refuse("openCypher", "query has no tokens")
    _check_brackets("openCypher", tokens)
    first = tokens[0]
    if first.kind != "word" or first.text.upper() not in CYPHER_START_KEYWORDS:
        raise _refuse("openCypher", f"a read must start with one of "
                                    f"{sorted(CYPHER_START_KEYWORDS)}, not {first.text!r}")
    _check_cypher_tokens(tokens)
    return text.rstrip().rstrip(";").rstrip()


def is_read_only_opencypher(query: Any) -> bool:
    """Boolean form of :func:`enforce_read_only_opencypher`."""
    try:
        enforce_read_only_opencypher(query)
    except ReadOnlyQueryError:
        return False
    return True


def enforce_cypher_filter_expression(expr: Any) -> str:
    """Validate a standalone openCypher boolean expression (no clauses)."""
    if not isinstance(expr, str) or not expr.strip():
        raise _refuse("openCypher", "filter expression must be a non-empty string")
    tokens = tokenize_cypher(expr)
    if any(t.kind == "semi" for t in tokens):
        raise _refuse("openCypher", "filter expression may not contain ';'")
    _check_brackets("openCypher", tokens)
    _check_cypher_tokens(tokens)
    for i, t in enumerate(tokens):
        if (t.kind == "word" and not _cypher_is_name(tokens, i)
                and t.text.upper() in CYPHER_CLAUSE_KEYWORDS):
            raise _refuse("openCypher", f"filter expression may not contain {t.text.upper()}")
    return expr.strip()


def cypher_top_level_tail(query: str) -> set[str]:
    """Upper-cased keywords after the last top-level RETURN (ORDER/SKIP/LIMIT/UNION...)."""
    tokens = _strip_trailing_semi("openCypher", tokenize_cypher(query))
    depth = 0
    last_return = -1
    words: list[tuple[int, str, int]] = []
    for i, t in enumerate(tokens):
        if t.kind == "punct" and t.text in _OPEN:
            depth += 1
        elif t.kind == "punct" and t.text in (")", "]", "}"):
            depth -= 1
        elif (t.kind == "word" and depth == 0 and not _cypher_is_name(tokens, i)
              and t.text.upper() in CYPHER_RESERVED_KEYWORDS):
            words.append((i, t.text.upper(), depth))
            if t.text.upper() == "RETURN":
                last_return = i
    seen = {w for _, w, _ in words}
    tail = {w for i, w, _ in words if i > last_return}
    if "UNION" in seen:
        tail.add("UNION")
    return tail


# ---------------------------------------------------------------------------
# Gremlin
# ---------------------------------------------------------------------------

#: Steps a read-only traversal may use (source steps, filter/map/branch/
#: reducing steps and modulators). Anything not listed is refused.
GREMLIN_READ_STEPS: frozenset[str] = frozenset({
    # source / start
    "V", "E", "inject", "with",
    # navigation
    "out", "in", "both", "outE", "inE", "bothE", "outV", "inV", "bothV", "otherV",
    # filters
    "has", "hasLabel", "hasId", "hasKey", "hasValue", "hasNot", "is", "where", "not",
    "and", "or", "filter", "dedup", "limit", "range", "skip", "tail", "sample",
    "simplePath", "cyclicPath", "timeLimit", "coin", "none", "discard",
    # maps / projections
    "values", "valueMap", "elementMap", "propertyMap", "properties", "key", "value",
    "id", "label", "select", "as", "project", "path", "constant", "identity", "map",
    "flatMap", "unfold", "fold", "count", "sum", "min", "max", "mean", "math",
    "groupCount", "group", "order", "by", "local", "barrier", "index", "loops",
    "tree", "cap", "aggregate", "store", "element",
    # branching / looping
    "repeat", "times", "until", "emit", "coalesce", "choose", "option", "optional",
    "union", "match",
    # string / collection helpers (read-only value transforms)
    "concat", "asString", "toLower", "toUpper", "length", "trim", "lTrim", "rTrim",
    "split", "substring", "replace", "reverse", "format", "asDate", "dateAdd",
    "dateDiff", "combine", "difference", "disjunct", "intersect", "conjoin", "merge",
    "product", "all", "any",
    # terminal / diagnostics
    "toList", "toSet", "next", "hasNext", "explain",
})

#: Write / side-effect / compute / I/O steps named explicitly.
GREMLIN_DENIED_STEPS: frozenset[str] = frozenset({
    "addV", "addE", "property", "drop", "sideEffect", "io", "call", "program",
    "mergeV", "mergeE", "withComputer", "withSideEffect", "withSack", "withStrategies",
    "withoutStrategies", "withBulk", "withPath", "subgraph", "sack", "pageRank",
    "peerPressure", "connectedComponent", "shortestPath", "iterate", "from", "to",
    "addVertex", "addEdge", "remove", "read", "write", "profile", "fail",
})

#: Enum / token classes whose members may be referenced (``Order.desc``).
GREMLIN_ENUM_CLASSES: frozenset[str] = frozenset({
    "T", "Order", "Column", "Scope", "Pop", "Direction", "Operator", "Pick", "WithOptions",
    "Merge", "DT",
})

#: Predicate classes (``P.gt(1)``, ``TextP.containing('x')``).
GREMLIN_PREDICATE_CLASSES: frozenset[str] = frozenset({"P", "TextP"})

#: Predicate functions (usable bare or via P./TextP.).
GREMLIN_PREDICATES: frozenset[str] = frozenset({
    "eq", "neq", "lt", "lte", "gt", "gte", "inside", "outside", "between", "within",
    "without", "not", "containing", "notContaining", "startingWith", "notStartingWith",
    "endingWith", "notEndingWith", "regex", "notRegex", "and", "or",
})

#: Bare static-import tokens allowed as arguments (``by(id)``, ``order().by(desc)``).
GREMLIN_BARE_TOKENS: frozenset[str] = frozenset({
    "id", "label", "key", "value", "keys", "values", "local", "global", "asc", "desc",
    "shuffle", "incr", "decr", "first", "last", "mixed", "all", "OUT", "IN", "BOTH",
    "any", "none", "true", "false", "null", "tokens", "tokens_id", "tokens_label",
    "second", "minute", "hour", "day",
})

_G_NUM_RE = re.compile(r"\d+(?:\.\d+)?(?:[eE][+-]?\d+)?[LlDdFfIiNnGgMm]?")
_G_PUNCT = ("(", ")", "[", "]", ",", ".", ":", "-")


def tokenize_gremlin(text: str) -> list[Token]:
    """Lex Gremlin (Groovy-flavoured) text. Raises on anything outside the subset."""
    out: list[Token] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
            continue
        if text.startswith("//", i) or text.startswith("/*", i):
            raise _refuse("Gremlin", "comments are not allowed")
        if ch in ("'", '"'):
            if text.startswith(ch * 3, i):
                raise _refuse("Gremlin", "triple-quoted strings are not allowed")
            j = i + 1
            while j < n and text[j] != ch:
                if text[j] == "\n":
                    raise _refuse("Gremlin", "newline inside string literal")
                j += 2 if text[j] == "\\" else 1
            if j >= n:
                raise _refuse("Gremlin", "unterminated string literal")
            literal = text[i:j + 1]
            if ch == '"' and "$" in literal:
                raise _refuse("Gremlin", "string interpolation ($ in double quotes) is not allowed")
            out.append(Token("string", literal, i))
            i = j + 1
            continue
        if ch == ";":
            out.append(Token("semi", ";", i))
            i += 1
            continue
        if ch.isdigit():
            m = _G_NUM_RE.match(text, i)
            assert m is not None
            out.append(Token("number", m.group(0), i))
            i = m.end()
            continue
        m = _WORD_RE.match(text, i)
        if m:
            out.append(Token("word", m.group(0), i))
            i = m.end()
            continue
        if ch in ("{", "}"):
            raise _refuse("Gremlin", "closures / lambdas ({ }) are not allowed")
        if ch == "=":
            raise _refuse("Gremlin", "assignments are not allowed")
        if ch in _G_PUNCT:
            out.append(Token("punct", ch, i))
            i += 1
            continue
        raise _refuse("Gremlin", f"unexpected character {ch!r} at offset {i}")
    return out


class _GremlinParser:
    """Recursive-descent check of the read-only Gremlin subset."""

    def __init__(self, tokens: list[Token]) -> None:
        self.t = tokens
        self.i = 0

    def peek(self, k: int = 0) -> Token | None:
        j = self.i + k
        return self.t[j] if j < len(self.t) else None

    def take(self) -> Token:
        tok = self.peek()
        if tok is None:
            raise _refuse("Gremlin", "unexpected end of query")
        self.i += 1
        return tok

    def expect(self, text: str) -> None:
        tok = self.take()
        if tok.kind != "punct" or tok.text != text:
            raise _refuse("Gremlin", f"expected {text!r} at offset {tok.pos}, got {tok.text!r}")

    def at_punct(self, text: str, k: int = 0) -> bool:
        tok = self.peek(k)
        return tok is not None and tok.kind == "punct" and tok.text == text

    # query := 'g' ('.' step)+
    def parse_query(self) -> None:
        root = self.take()
        if root.kind != "word" or root.text != "g":
            raise _refuse("Gremlin", f"the traversal must start from 'g', not {root.text!r}")
        if not self.at_punct("."):
            raise _refuse("Gremlin", "a traversal needs at least one step after 'g'")
        self.parse_chain()
        if self.peek() is not None:
            tok = self.peek()
            assert tok is not None
            raise _refuse("Gremlin", f"unexpected {tok.text!r} after the traversal")

    def parse_chain(self) -> None:
        while self.at_punct("."):
            self.take()
            self.parse_step()

    def parse_step(self) -> None:
        tok = self.take()
        if tok.kind != "word":
            raise _refuse("Gremlin", f"expected a step name at offset {tok.pos}")
        name = tok.text
        if name in GREMLIN_DENIED_STEPS:
            raise _refuse("Gremlin", f"step {name}() is not allowed")
        if name not in GREMLIN_READ_STEPS:
            raise _refuse("Gremlin", f"unknown step {name}() is not on the read allowlist")
        self.parse_args()

    def parse_args(self) -> None:
        self.expect("(")
        if self.at_punct(")"):
            self.take()
            return
        while True:
            self.parse_arg()
            if self.at_punct(","):
                self.take()
                continue
            self.expect(")")
            return

    def parse_arg(self) -> None:
        tok = self.peek()
        if tok is None:
            raise _refuse("Gremlin", "unexpected end of query in arguments")
        if tok.kind in ("string", "number"):
            self.take()
            return
        if tok.kind == "punct" and tok.text == "-":
            self.take()
            nxt = self.take()
            if nxt.kind != "number":
                raise _refuse("Gremlin", f"expected a number after '-' at offset {nxt.pos}")
            return
        if tok.kind == "punct" and tok.text == "[":
            self.parse_collection()
            return
        if tok.kind != "word":
            raise _refuse("Gremlin", f"unexpected {tok.text!r} at offset {tok.pos}")
        name = tok.text
        if name == "__":
            self.take()
            if not self.at_punct("."):
                raise _refuse("Gremlin", "anonymous traversal '__' needs a step")
            self.parse_chain()
            return
        if name in GREMLIN_ENUM_CLASSES and self.at_punct(".", 1):
            self.take()
            self.take()
            member = self.take()
            if member.kind != "word":
                raise _refuse("Gremlin", f"bad {name}. member at offset {member.pos}")
            return
        if name in GREMLIN_PREDICATE_CLASSES and self.at_punct(".", 1):
            self.take()
            self.take()
            self.parse_predicate_call()
            return
        if self.at_punct("(", 1):
            # Bare call: anonymous step (out('x')) or predicate (gt(1)).
            if name in GREMLIN_PREDICATES and name not in GREMLIN_READ_STEPS:
                self.parse_predicate_call()
                return
            self.parse_step()
            self.parse_chain()
            return
        if name in GREMLIN_BARE_TOKENS:
            self.take()
            return
        raise _refuse("Gremlin", f"unknown identifier {name!r} at offset {tok.pos}")

    def parse_predicate_call(self) -> None:
        tok = self.take()
        if tok.kind != "word" or tok.text not in GREMLIN_PREDICATES:
            raise _refuse("Gremlin", f"unknown predicate {tok.text!r}")
        self.parse_args()
        while self.at_punct(".") and (self.peek(1) or Token("", "", 0)).text in ("and", "or"):
            self.take()
            self.parse_predicate_call()

    def parse_collection(self) -> None:
        """List ``[a, b]`` or map ``[k: v]`` literal of plain values."""
        self.expect("[")
        if self.at_punct("]"):
            self.take()
            return
        while True:
            self.parse_arg()
            if self.at_punct(":"):
                self.take()
                self.parse_arg()
            if self.at_punct(","):
                self.take()
                continue
            self.expect("]")
            return


def enforce_read_only_gremlin(query: Any) -> str:
    """Return the Gremlin text (trailing ``;`` removed) when it is one read traversal."""
    if not isinstance(query, str):
        raise _refuse("Gremlin", f"query must be a string, got {type(query).__name__}")
    text = query.strip()
    if not text:
        raise _refuse("Gremlin", "empty query")
    tokens = _strip_trailing_semi("Gremlin", tokenize_gremlin(text))
    if not tokens:
        raise _refuse("Gremlin", "query has no tokens")
    _GremlinParser(tokens).parse_query()
    return text.rstrip().rstrip(";").rstrip()


def is_read_only_gremlin(query: Any) -> bool:
    """Boolean form of :func:`enforce_read_only_gremlin`."""
    try:
        enforce_read_only_gremlin(query)
    except ReadOnlyQueryError:
        return False
    return True


def enforce_gremlin_filter_steps(fragment: Any) -> str:
    """Validate a step fragment such as ``.has('k', 'v').where(out('x'))``."""
    if not isinstance(fragment, str) or not fragment.strip().startswith("."):
        raise _refuse("Gremlin", "filter must be a step chain starting with '.'")
    enforce_read_only_gremlin("g.V()" + fragment.strip())
    return fragment.strip()


__all__ = [
    "CYPHER_ALLOWED_NAMESPACES",
    "CYPHER_CLAUSE_KEYWORDS",
    "CYPHER_READ_KEYWORDS",
    "CYPHER_RESERVED_KEYWORDS",
    "CYPHER_START_KEYWORDS",
    "CYPHER_WRITE_KEYWORDS",
    "GREMLIN_BARE_TOKENS",
    "GREMLIN_DENIED_STEPS",
    "GREMLIN_ENUM_CLASSES",
    "GREMLIN_PREDICATES",
    "GREMLIN_PREDICATE_CLASSES",
    "GREMLIN_READ_STEPS",
    "Token",
    "cypher_top_level_tail",
    "enforce_cypher_filter_expression",
    "enforce_gremlin_filter_steps",
    "enforce_read_only_gremlin",
    "enforce_read_only_opencypher",
    "is_read_only_gremlin",
    "is_read_only_opencypher",
    "tokenize_cypher",
    "tokenize_gremlin",
]
