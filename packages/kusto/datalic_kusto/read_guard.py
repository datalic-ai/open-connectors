"""Read-only guard for KQL (Kusto Query Language).

A Kusto request is either a **query** (KQL: ``let`` statements and one tabular
expression, separated by ``;``) or a **management command** (text starting
with ``.``: ``.drop table``, ``.set-or-append``, ``.ingest``, ``.alter``,
``.purge``...). Management commands are what write, so they are refused
wherever a statement starts. Inside a query a few things still reach outside
the database or run code, and they are refused too:

* ``set <option>`` statements — request options (``set notruncation``)
  belong to the connector, not to query text;
* ``externaldata`` — reads any URL with the cluster's identity;
* the plugins that run code or call other services: ``python``, ``r``,
  ``sql_request``, ``mysql_request``, ``postgresql_request``,
  ``cosmosdb_sql_request``, ``http_request``, ``http_request_post``,
  ``azure_digital_twins_query_request``, ``ai_*``.

Literals and comments are removed before anything is judged, so a word
inside a string never refuses a query, and a ``.drop`` hidden after a comment
or a string still does.
"""

from __future__ import annotations

import re

MAX_QUERY_CHARS = 40000

#: ``evaluate <plugin>(...)`` plugins refused on a read-only connection.
REFUSED_PLUGINS = frozenset({
    "python", "r", "sql_request", "mysql_request", "postgresql_request", "cosmosdb_sql_request",
    "http_request", "http_request_post", "azure_digital_twins_query_request",
})
#: Words refused anywhere outside literals.
REFUSED_WORDS = frozenset({"externaldata", "external_data"})

_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class KqlQueryRefused(ValueError):
    """The text is not a provably read-only KQL query."""


def strip_literals(text: str) -> str:
    """``text`` with comments removed and every string literal replaced by ``''``.

    Handles ``'...'`` / ``"..."`` (backslash escapes), verbatim ``@'...'`` /
    ``@"..."`` (doubled quote escapes), multi-line ```` ```...``` ```` and the
    obfuscated ``h'...'`` / ``H"..."`` forms. Raises on an unterminated one.
    """
    out: list[str] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            continue
        if text.startswith("```", i) or text.startswith("~~~", i):
            fence = text[i:i + 3]
            j = text.find(fence, i + 3)
            if j < 0:
                raise KqlQueryRefused("unterminated multi-line string")
            out.append("''")
            i = j + 3
            continue
        verbatim = ch == "@" and i + 1 < n and text[i + 1] in "'\""
        prefixed = ch in "hH" and i + 1 < n and text[i + 1] in "'\"" and (i == 0 or not text[i - 1].isalnum())
        if ch in "'\"" or verbatim or prefixed:
            start = i + 1 if (verbatim or prefixed) else i
            q = text[start]
            j = start + 1
            while True:
                if j >= n:
                    raise KqlQueryRefused("unterminated string")
                c = text[j]
                if not verbatim and c == "\\":
                    j += 2
                    continue
                if c == q:
                    if verbatim and j + 1 < n and text[j + 1] == q:
                        j += 2
                        continue
                    break
                j += 1
            out.append("''")
            i = j + 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def statements(text: str) -> list[str]:
    """The ``;``-separated statements of literal-free text (empty ones dropped)."""
    return [s.strip() for s in text.split(";") if s.strip()]


def assert_read_only(query: object) -> str:
    """Return the query (trimmed, no trailing ``;``) or raise :class:`KqlQueryRefused`."""
    if not isinstance(query, str):
        raise KqlQueryRefused(f"a KQL query must be text, got {type(query).__name__}")
    if not query.strip():
        raise KqlQueryRefused("the query is empty")
    if len(query) > MAX_QUERY_CHARS:
        raise KqlQueryRefused(f"the query is longer than {MAX_QUERY_CHARS} characters")
    bare = strip_literals(query)
    stmts = statements(bare)
    if not stmts:
        raise KqlQueryRefused("no query found")
    for st in stmts:
        if st.startswith("."):
            cmd = st.split(None, 1)[0]
            raise KqlQueryRefused(f"Read-only mode: management command {cmd} is not allowed")
        first = (_WORD.match(st) or [""])[0].lower()
        if first == "set":
            raise KqlQueryRefused("Read-only mode: set statements are not allowed")
    # A management command can also follow a line break inside one statement's text.
    if re.search(r"(^|\n)\s*\.[A-Za-z]", bare):
        raise KqlQueryRefused("Read-only mode: management commands are not allowed")
    words = [w.lower() for w in _WORD.findall(bare)]
    bad = sorted(set(words) & REFUSED_WORDS)
    if bad:
        raise KqlQueryRefused(f"Read-only mode: {', '.join(bad)} reads outside the database and is not allowed")
    for m in re.finditer(r"\bevaluate\b\s*(?:hint\.\w+\s*=\s*\w+\s*)*([A-Za-z_][A-Za-z0-9_]*)", bare, re.I):
        plugin = m.group(1).lower()
        if plugin in REFUSED_PLUGINS or plugin.startswith("ai_"):
            raise KqlQueryRefused(f"Read-only mode: the {plugin} plugin is not allowed")
    if (_WORD.match(stmts[-1]) or [""])[0].lower() in ("let", "declare", "alias", "restrict", "pattern"):
        raise KqlQueryRefused("the query must end with a tabular expression, not a let statement")
    return query.strip().rstrip(";").rstrip()


_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_ .\-]{0,1023}$")


_QUOTED_NAME = re.compile(r"^\[\s*(['\"])(.*)\1\s*\]$|^(['\"])(.*)\3$")
_BARE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def check_name(name: str, what: str = "name") -> str:
    """The plain entity name, when ``name`` is a valid Kusto name (bare, ``['x']`` or ``'x'``), else raise.

    Callers that echo a listed name back may hand it quoted the way Kusto
    writes it, or with the brackets stripped by a generic name splitter
    (``'AppLogs'``): both mean the plain name.
    """
    if isinstance(name, str):
        m = _QUOTED_NAME.match(name.strip())
        if m:
            name = m.group(2) if m.group(2) is not None else m.group(4)
    if not isinstance(name, str) or not _NAME.match(name) or name.endswith(" ") or "'" in name:
        raise KqlQueryRefused(f"invalid {what}: {name!r}")
    return name


def quote_name(name: str) -> str:
    """Bracket-quote an entity name: ``['my table']``."""
    return f"['{check_name(name)}']"


def display_name(name: str) -> str:
    """How a listed name is written: bare when it is a plain identifier, else ``['name']``."""
    plain = check_name(name)
    return plain if _BARE.match(plain) else quote_name(plain)


__all__ = ["KqlQueryRefused", "REFUSED_PLUGINS", "REFUSED_WORDS", "assert_read_only", "check_name",
           "display_name", "quote_name", "statements", "strip_literals"]
